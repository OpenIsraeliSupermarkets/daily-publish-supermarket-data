FROM node:20.19.6-trixie-slim as base

ENV TZ="Asia/Jerusalem"

ARG PY_VERSION="3.11.0"

ENV HOME="/root"
WORKDIR ${HOME}
RUN apt-get update && apt-get install -y git libbz2-dev libncurses-dev libreadline-dev libffi-dev libssl-dev build-essential python3-dev curl wget
RUN git clone --depth=1 https://github.com/pyenv/pyenv.git .pyenv
ENV PYENV_ROOT="${HOME}/.pyenv"
ENV PATH="${PYENV_ROOT}/shims:${PYENV_ROOT}/bin:${PATH}"

RUN pyenv install $PY_VERSION
RUN pyenv global $PY_VERSION

WORKDIR /usr/src/app
COPY requirements.txt .

RUN pip install -r requirements.txt

COPY requirements-dev.txt .
RUN pip install -r requirements-dev.txt

COPY . .

FROM base as dev
RUN pip install -r requirements-dev.txt

FROM dev as testing
CMD python system_tests/main.py && python -m pytest .

FROM base as data_processing
# The release tag this image was built for; the code reports it (FETCHER_VERSION).
# A local build without --build-arg reports "dev".
ARG FETCHER_VERSION=dev
ENV FETCHER_VERSION=${FETCHER_VERSION}
LABEL org.opencontainers.image.version=${FETCHER_VERSION}
# exec form, so python is PID 1 and receives SIGTERM from docker stop (#108)
CMD ["python", "main.py"]
