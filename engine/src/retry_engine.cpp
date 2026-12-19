#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <string>
#include <string_view>

namespace relaydesk {

enum class BreakerState { Closed, Open, HalfOpen };

// Deterministic SplitMix64 PRNG for reproducible full-jitter exponential backoff.
class SplitMix64 {
public:
    explicit SplitMix64(uint64_t seed) noexcept : state_(seed) {}

    uint64_t next_u64() noexcept {
        uint64_t z = (state_ += 0x9e3779b97f4a7c15ULL);
        z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
        z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
        return z ^ (z >> 31);
    }

    uint64_t uniform(uint64_t upper_inclusive) noexcept {
        if (upper_inclusive == 0) return 0;
        return next_u64() % (upper_inclusive + 1);
    }

private:
    uint64_t state_;
};

// FNV-1a 64-bit hash for deterministic idempotency-key sharding.
constexpr uint64_t fnv1a_64(std::string_view input) noexcept {
    uint64_t hash = 14695981039346656037ULL;
    for (unsigned char c : input) {
        hash ^= static_cast<uint64_t>(c);
        hash *= 1099511628211ULL;
    }
    return hash;
}

uint32_t compute_full_jitter_backoff_ms(
    uint32_t attempt,
    uint32_t base_ms,
    uint32_t cap_ms,
    uint64_t seed
) noexcept {
    const uint32_t clamped_attempt = std::min<uint32_t>(attempt, 20);
    const uint64_t raw = static_cast<uint64_t>(base_ms) << clamped_attempt;
    const uint64_t ceil_ms = std::min<uint64_t>(raw, static_cast<uint64_t>(cap_ms));
    SplitMix64 rng(seed ^ (static_cast<uint64_t>(attempt) * 0x517cc1b727220a95ULL));
    return static_cast<uint32_t>(rng.uniform(ceil_ms));
}

class CircuitBreaker {
public:
    CircuitBreaker(uint32_t failure_threshold, uint64_t cooldown_ms, uint32_t half_open_successes)
        : failure_threshold_(std::max<uint32_t>(1, failure_threshold)),
          cooldown_ms_(cooldown_ms),
          half_open_successes_(std::max<uint32_t>(1, half_open_successes)) {}

    bool allow_request(uint64_t now_ms) noexcept {
        if (state_ == BreakerState::Open) {
            if (now_ms >= opened_at_ms_ + cooldown_ms_) {
                state_ = BreakerState::HalfOpen;
                probe_successes_ = 0;
                return true;
            }
            return false;
        }
        return true;
    }

    void record_success(uint64_t /*now_ms*/) noexcept {
        if (state_ == BreakerState::HalfOpen) {
            probe_successes_ += 1;
            if (probe_successes_ >= half_open_successes_) {
                state_ = BreakerState::Closed;
                consecutive_failures_ = 0;
                probe_successes_ = 0;
            }
        } else {
            consecutive_failures_ = 0;
        }
    }

    void record_failure(uint64_t now_ms) noexcept {
        if (state_ == BreakerState::HalfOpen) {
            state_ = BreakerState::Open;
            opened_at_ms_ = now_ms;
            probe_successes_ = 0;
            return;
        }
        consecutive_failures_ += 1;
        if (consecutive_failures_ >= failure_threshold_) {
            state_ = BreakerState::Open;
            opened_at_ms_ = now_ms;
        }
    }

    BreakerState state() const noexcept { return state_; }

private:
    uint32_t failure_threshold_;
    uint64_t cooldown_ms_;
    uint32_t half_open_successes_;
    BreakerState state_{BreakerState::Closed};
    uint32_t consecutive_failures_{0};
    uint32_t probe_successes_{0};
    uint64_t opened_at_ms_{0};
};

int run_self_test() {
    for (uint32_t attempt = 0; attempt < 12; ++attempt) {
        const uint32_t d1 = compute_full_jitter_backoff_ms(attempt, 100, 5000, 42);
        const uint32_t d2 = compute_full_jitter_backoff_ms(attempt, 100, 5000, 42);
        assert(d1 == d2);
        assert(d1 <= 5000);
    }

    CircuitBreaker cb(3, 1000, 2);
    assert(cb.state() == BreakerState::Closed);
    cb.record_failure(100);
    cb.record_failure(200);
    assert(cb.state() == BreakerState::Closed);
    cb.record_failure(300);
    assert(cb.state() == BreakerState::Open);
    assert(!cb.allow_request(500));
    assert(cb.allow_request(1300));
    assert(cb.state() == BreakerState::HalfOpen);
    cb.record_success(1350);
    assert(cb.state() == BreakerState::HalfOpen);
    cb.record_success(1400);
    assert(cb.state() == BreakerState::Closed);

    cb.record_failure(1500);
    cb.record_failure(1510);
    cb.record_failure(1520);
    assert(cb.state() == BreakerState::Open);
    assert(cb.allow_request(2600));
    cb.record_failure(2610);
    assert(cb.state() == BreakerState::Open);

    const uint64_t h1 = fnv1a_64("order-123");
    const uint64_t h2 = fnv1a_64("order-123");
    assert(h1 == h2);
    assert(h1 != fnv1a_64("order-124"));

    std::cout << "{\"self_test\":\"ok\"}\n";
    return 0;
}

int run_benchmark(uint64_t iterations) {
    CircuitBreaker cb(5, 1000, 2);
    volatile uint64_t sink = 0;
    const auto t0 = std::chrono::steady_clock::now();

    for (uint64_t i = 0; i < iterations; ++i) {
        const uint64_t now_ms = i;
        if (cb.allow_request(now_ms)) {
            if ((i & 31ULL) == 0ULL) {
                cb.record_failure(now_ms);
            } else {
                cb.record_success(now_ms);
            }
        }
        const uint32_t delay = compute_full_jitter_backoff_ms(
            static_cast<uint32_t>(i & 7ULL), 50, 5000, i + 77
        );
        sink = sink + delay + (fnv1a_64("idem-key") & 15ULL);
    }

    const auto t1 = std::chrono::steady_clock::now();
    const double elapsed_ms =
        std::chrono::duration<double, std::milli>(t1 - t0).count();
    const double ops_per_sec =
        elapsed_ms > 0.0 ? (static_cast<double>(iterations) / (elapsed_ms / 1000.0)) : 0.0;
    const double ns_per_op =
        iterations > 0 ? ((elapsed_ms * 1e6) / static_cast<double>(iterations)) : 0.0;

    std::cout << "{"
              << "\"iterations\":" << iterations << ","
              << "\"elapsed_ms\":" << elapsed_ms << ","
              << "\"ops_per_sec\":" << static_cast<uint64_t>(ops_per_sec) << ","
              << "\"ns_per_op\":" << ns_per_op << ","
              << "\"sink\":" << sink
              << "}\n";
    return 0;
}

}  // namespace relaydesk

int main(int argc, char** argv) {
    if (argc < 2) {
        std::cerr << "Usage: retry_engine --self-test | --bench <N> | --plan <key> <attempt> <base_ms> <cap_ms> <shards>\n";
        return 1;
    }
    const std::string_view cmd(argv[1]);
    if (cmd == "--self-test") {
        return relaydesk::run_self_test();
    }
    if (cmd == "--bench") {
        const uint64_t n = (argc >= 3) ? std::stoull(argv[2]) : 200000ULL;
        return relaydesk::run_benchmark(n);
    }
    if (cmd == "--plan" && argc >= 7) {
        const std::string_view key(argv[2]);
        const uint32_t attempt = static_cast<uint32_t>(std::stoul(argv[3]));
        const uint32_t base_ms = static_cast<uint32_t>(std::stoul(argv[4]));
        const uint32_t cap_ms = static_cast<uint32_t>(std::stoul(argv[5]));
        const uint32_t shards = std::max<uint32_t>(1, static_cast<uint32_t>(std::stoul(argv[6])));
        const uint64_t hash = relaydesk::fnv1a_64(key);
        const uint32_t delay = relaydesk::compute_full_jitter_backoff_ms(attempt, base_ms, cap_ms, hash);
        std::cout << "{"
                  << "\"shard\":" << (hash % shards) << ","
                  << "\"hash\":\"" << hash << "\","
                  << "\"delay_ms\":" << delay
                  << "}\n";
        return 0;
    }
    std::cerr << "Unknown command.\n";
    return 1;
}
