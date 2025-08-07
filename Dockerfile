FROM python:3.12-slim

WORKDIR /app

COPY raft.py /app/raft.py

CMD ["python", "raft.py"]