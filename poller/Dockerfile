FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --upgrade pip && pip install -r requirements.txt

RUN useradd --system --create-home --shell /usr/sbin/nologin poller

COPY cacti_poller.py config.yml ./
RUN chown -R poller:poller /app

USER poller

CMD ["python", "-u", "/app/cacti_poller.py"]
