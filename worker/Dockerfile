FROM python:3.9-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Download NLTK vader_lexicon
RUN python -m nltk.downloader vader_lexicon

# Install procps for healthcheck
RUN apt-get update && apt-get install -y procps && rm -rf /var/lib/apt/lists/*

COPY . .

CMD ["python", "worker.py"]
