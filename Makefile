PYTHON ?= python3
TEST_ARTIFACTS ?= /tmp/coverage

.PHONY: install dev_install static_type_check pylint style_check test ui_install ui_dev ui_build ui_test

install:
	$(PYTHON) -m pip install --upgrade pip setuptools
	$(PYTHON) -m pip install -r requirements.txt

dev_install: install
	$(PYTHON) -m pip install -r dev-requirements.txt

static_type_check:
	$(PYTHON) -m mypy media_downloader.py utils module --ignore-missing-imports

pylint:
	$(PYTHON) -m pylint media_downloader.py utils module -r y

style_check: static_type_check pylint

test:
	$(PYTHON) -m pytest --cov media_downloader --doctest-modules \
		--cov utils \
		--cov module \
		--cov-report term-missing \
		--cov-report html:${TEST_ARTIFACTS} \
		--junit-xml=${TEST_ARTIFACTS}/media-downloader.xml \
		tests/

ui_install:
	cd web-ui && npm ci

ui_dev:
	cd web-ui && npm run dev

ui_build:
	cd web-ui && npm run build

ui_test:
	cd web-ui && npm test
