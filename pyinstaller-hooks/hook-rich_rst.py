######################################################################
#
# File: pyinstaller-hooks/hook-rich_rst.py
#
# Copyright 2026 Backblaze Inc. All Rights Reserved.
#
# License https://www.backblaze.com/using_b2_code.html
#
######################################################################

from PyInstaller.utils.hooks import collect_submodules, copy_metadata

# rich_rst looks up its own package metadata on import and vendors a docutils
# subset under a PEP 420 namespace package (_vendor) whose languages, parsers,
# directives, readers, and writers are loaded dynamically via importlib.import_module.
datas = copy_metadata('rich-rst')
hiddenimports = collect_submodules('rich_rst') + collect_submodules('rich_rst._vendor.docutils')
