FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN pip install --no-cache-dir . && useradd -m raft && mkdir /data /results && chown raft /data /results
USER raft
EXPOSE 7000 9000
ENTRYPOINT ["raftkv-server"]
