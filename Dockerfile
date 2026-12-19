FROM gcc:13-bookworm AS cpp-builder
WORKDIR /src
COPY engine/src/retry_engine.cpp .
RUN g++ -std=c++20 -O2 -Wall -Wextra -Werror retry_engine.cpp -o /retry_engine

FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --from=cpp-builder /retry_engine /app/engine/build/retry_engine
COPY backend /app/backend
COPY web /app/web
EXPOSE 8000
CMD ["uvicorn", "backend.app.main:app", "--host", "0.0.0.0", "--port", "8000"]
