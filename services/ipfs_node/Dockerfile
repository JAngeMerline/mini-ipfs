FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ipfs_node ./ipfs_node

EXPOSE 8000
HEALTHCHECK --interval=3s --timeout=3s --start-period=5s --retries=20 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/health', timeout=2)"
CMD ["uvicorn", "ipfs_node.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
