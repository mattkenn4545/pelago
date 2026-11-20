VERSION := $(shell dpkg-parsechangelog -S Version)
DIST_DIR := dist
CORE_DEB := $(DIST_DIR)/pelago_$(VERSION)_all.deb
CHIA_DEB := $(DIST_DIR)/pelago-chia_$(VERSION)_all.deb

.PHONY: all deb test lint clean

all: test deb lint

deb:
	mkdir -p $(DIST_DIR)
	rm -f $(DIST_DIR)/*.deb
	dpkg-buildpackage -us -uc -b
	mv -f ../pelago_$(VERSION)_* ../pelago-chia_$(VERSION)_* $(DIST_DIR)/
	dh_clean
	@echo "Built packages: $(CORE_DEB) $(CHIA_DEB)"

test:
	python3 -m unittest discover -s tests/unit -v
	bash tests/smoke-test.sh
	bash tests/packaging-test.sh

lint: deb
	lintian $(CORE_DEB) $(CHIA_DEB)

clean:
	dh_clean
	rm -rf $(DIST_DIR)
