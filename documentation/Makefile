# Minimal makefile for the Sphinx documentation (deliberately not part of the EPICS build).
# Needs the Python packages in requirements.txt, and Graphviz's dot for the drawings.
#
#   make html       HTML site in build/html
#   make latexpdf   PDF manual in build/latex (needs latexmk and a TeX distribution)
#   make check      HTML build that fails on any warning, including broken references

SPHINXOPTS    ?=
SPHINXBUILD   ?= sphinx-build
SOURCEDIR     = .
BUILDDIR      = build

help:
	@$(SPHINXBUILD) -M help "$(SOURCEDIR)" "$(BUILDDIR)" $(SPHINXOPTS) $(O)

check:
	@$(SPHINXBUILD) -M html "$(SOURCEDIR)" "$(BUILDDIR)" -W --keep-going -n $(SPHINXOPTS) $(O)

.PHONY: help check Makefile

# Route all other targets to Sphinx's "make mode".
%: Makefile
	@$(SPHINXBUILD) -M $@ "$(SOURCEDIR)" "$(BUILDDIR)" $(SPHINXOPTS) $(O)
