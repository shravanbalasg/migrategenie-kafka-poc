FROM python:3.10-slim

WORKDIR /app

RUN ls
COPY . /app

COPY requirements.txt .

# Install dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy .env if needed (optional, for local dev)
# COPY ../.env /app/.env

CMD ["python", "-m", "src.main"]
