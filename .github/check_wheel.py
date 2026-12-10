"""Check built wheels before they are uploaded.

    python .github/check_wheel.py dist/*.whl

A wheel may contain only the tqsdk_rs package and its dist-info, must carry the extension
module, the support table and the attribution files, and must not leak a build machine's
home directory (Rust embeds source paths in panic messages).
"""
import re
import sys
import zipfile

REQUIRED = ("tqsdk_rs/_support.json", "tqsdk_rs/LICENSE-tqsdk", "tqsdk_rs/NOTICE-tqsdk",
            "tqsdk_rs/NOTICE.expired_instruments")
ABSOLUTE = re.compile(rb"/(?:Users|home|root)/[A-Za-z0-9_.-]+/|[A-Za-z]:\\\\?Users\\\\?[A-Za-z0-9_.-]+")


def problems(path):
    with zipfile.ZipFile(path) as wheel:
        names = wheel.namelist()
        for name in names:
            top = name.split("/")[0]
            if top != "tqsdk_rs" and not top.endswith(".dist-info"):
                yield f"unexpected file {name}"
            if hits := set(ABSOLUTE.findall(wheel.read(name))):
                yield f"{name} contains build paths {sorted(h.decode(errors='replace') for h in hits)}"
        for name in REQUIRED:
            if name not in names:
                yield f"missing {name}"
        if not any(re.fullmatch(r"tqsdk_rs/_core\..*\.(so|pyd)", n) for n in names):
            yield "missing the extension module"


def main(paths):
    failed = 0
    for path in paths:
        found = list(problems(path))
        failed += bool(found)
        print(f"{path}: {'ok' if not found else '; '.join(found)}")
    return 1 if failed or not paths else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
