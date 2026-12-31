FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# the multi-site public bot lives in this file in the repo
COPY ["bot (3).py", "bot.py"]

ENV PORT=8000
EXPOSE 8000
CMD ["python", "-u", "bot.py"]
