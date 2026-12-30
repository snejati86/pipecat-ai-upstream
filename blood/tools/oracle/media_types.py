#!/usr/bin/env python3
"""Write the types that Python's `mimetypes` knows by itself, for the runner's uploads and downloads.

usage: python3.12 tools/oracle/media_types.py > pipecat/runner/media_types_generated.blood
"""
import mimetypes

mimetypes.knownfiles = []
mimetypes.init()


def table(name, doc, pairs):
    print(f"\n/// {doc}\npriv const {name}: [(str, str); {len(pairs)}] = [")
    line = "   "
    for a, b in sorted(pairs.items()):
        item = f' ("{a}", "{b}"),'
        if len(line) + len(item) > 150:
            print(line)
            line = "   "
        line += item
    print(f"{line}\n]")


print("/// Written by `tools/oracle/media_types.py` from Python's `mimetypes`. Do not edit.\nnamespace pipecat.runner")
strict, common = mimetypes._db.types_map[True], mimetypes._db.types_map[False]
table("MEDIA_TYPES", "By the ending of a file's name.", strict)
table("COMMON_MEDIA_TYPES", "Types that no authority has registered.", common)
table("MEDIA_SUFFIXES", "Short for two endings.", mimetypes._db.suffix_map)
table("MEDIA_ENCODINGS", "Endings that say how the file is packed.", mimetypes._db.encodings_map)
