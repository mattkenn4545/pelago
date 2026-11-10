PACKAGE := chia-plot-vault
VERSION := $(shell dpkg-parsechangelog -S Version)
DIST_DIR := dist
DEB_FILE := $(DIST_DIR)/$(PACKAGE)_$(VERSION)_all.deb

.PHONY: all deb test lint clean

all: test deb lint

deb:
	mkdir -p $(DIST_DIR)
	dpkg-buildpackage -us -uc -b
	mv -f ../$(PACKAGE)_$(VERSION)_* $(DIST_DIR)/
	dh_clean
	@echo "Built package: $(DEB_FILE)"

test:
	bash tests/smoke-test.sh

lint: deb
	lintian $(DEB_FILE)

clean:
	dh_clean
	rm -rf $(DIST_DIR)
