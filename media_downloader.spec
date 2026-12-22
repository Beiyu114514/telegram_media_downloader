# -*- mode: python ; coding: utf-8 -*-
from PyInstaller.utils.hooks import collect_data_files

_extra_datas = []
try:
    _extra_datas.extend(collect_data_files('tzdata'))
except Exception:
    pass


a = Analysis(
    ['media_downloader.py'],
    pathex=[],
    binaries=[],
    datas=[('./module/static/','./module/static'), ('./module/parsetab.py','./module/'),('./module/parser.out','./module/')] + _extra_datas,
    hiddenimports=['waitress', 'tzdata'],
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=[],
    noarchive=False,
    optimize=0,
)
pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    name='tdl',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=True,
    console=True,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
    contents_directory='.',
)
coll = COLLECT(
    exe,
    a.binaries,
    a.datas,
    strip=False,
    upx=True,
    upx_exclude=[],
    name='tdl',
)
