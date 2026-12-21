"""for package download"""

import platform


def get_exe_ext() -> str:
    """Get exe ext
    Returns
    -------
    str
        if on Windows return ".exe", otherwise return ""
    """
    if "windows" in platform.system().lower():
        return ".exe"
    return ""
