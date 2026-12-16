FROM mem0-dev-mem0:latest
LABEL org.opencontainers.image.revision="ab0c2ddfffd8cffc2547039f40bdf7edd33b8abf"
COPY mem0/ /eval/mem0/
COPY server/ /eval/server/
ENV PYTHONPATH=/eval PYTHONDONTWRITEBYTECODE=1
WORKDIR /eval/server
RUN python -B -c "import mem0; assert mem0.__file__.startswith('/eval/mem0/')"
CMD ["sh","-ec","alembic upgrade head && exec python -m uvicorn main:app --host 0.0.0.0 --port 8000"]
