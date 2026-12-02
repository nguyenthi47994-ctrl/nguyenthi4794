"""Doi file .bas co chu Viet sang ban ASCII: chu trong "..." -> VN("...\\uXXXX...")."""
import re
import sys


def lint(src: str) -> None:
    """Loi Excel hay bat ma LibreOffice bo qua: khai bao muc module nam SAU Sub/Function."""
    import re
    thay_thu_tuc = False
    for n, line in enumerate(src.splitlines(), 1):
        if re.match(r"^(Public |Private |Friend |Static )?(Sub|Function|Property)\b", line):
            thay_thu_tuc = True
        elif thay_thu_tuc and re.match(r"^(Public |Private |Dim |Const |Global )", line):
            raise SystemExit(f"Dong {n}: khai bao muc module nam sau Sub/Function (Excel se bao Compile error): {line}")


def convert(src: str) -> str:
    lint(src)
    out = []
    for n, line in enumerate(src.splitlines(), 1):
        if line.strip().startswith("'"):
            if any(ord(c) > 127 for c in line):
                raise SystemExit(f"Dong {n}: comment co chu co dau: {line}")
            out.append(line)
            continue
        res = []
        i = 0
        while i < len(line):
            ch = line[i]
            if ch == '"':
                j = i + 1
                lit = []
                while j < len(line):
                    if line[j] == '"':
                        if j + 1 < len(line) and line[j + 1] == '"':
                            lit.append('""')
                            j += 2
                            continue
                        break
                    lit.append(line[j])
                    j += 1
                else:
                    raise SystemExit(f"Dong {n}: thieu dau nhay dong")
                text = "".join(lit)
                if any(ord(c) > 127 for c in text):
                    text = "".join(c if ord(c) < 128 else "\\u%04X" % ord(c) for c in text)
                    res.append('VN("' + text + '")')
                else:
                    res.append('"' + text + '"')
                i = j + 1
            else:
                if ord(ch) > 127:
                    raise SystemExit(f"Dong {n}: chu co dau ngoai chuoi: {line}")
                res.append(ch)
                i += 1
        out.append("".join(res))
    return "\r\n".join(out) + "\r\n"


if __name__ == "__main__":
    sys.stdout.write(convert(open(sys.argv[1], encoding="utf8").read()))
