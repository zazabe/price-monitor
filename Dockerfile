FROM python:3.13-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY monitor.py .

# Override at runtime: -v ./config.toml:/config/config.toml:ro
COPY config.toml /config/config.toml

CMD ["python", "-u", "monitor.py", "-c", "/config/config.toml"]
