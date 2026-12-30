FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y openjdk-17-jre-headless procps
WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt
