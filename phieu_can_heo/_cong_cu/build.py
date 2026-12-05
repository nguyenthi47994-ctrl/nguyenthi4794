"""Dong goi file phieu can heo.

Cach chay:  python3 build.py <file_goc.xlsm> <file_ra.xlsm>
- Doc macro trong vba/*.bas (UTF-8), doi chu co dau trong chuoi thanh ChrW(...)
- Mo file goc bang LibreOffice, thay/them module, luu tam -> lay vbaProject.bin
- Ghep vbaProject.bin moi vao file goc (giu nguyen moi thu khac cua file goc)
"""
import os, re, sys, glob, time, shutil, zipfile, subprocess, tempfile, unicodedata

HERE = os.path.dirname(os.path.abspath(__file__))


# ---------- 1. Doi chuoi tieng Viet sang ChrW ----------
def _expr(content):
    """content: noi dung chuoi VBA (da co "" ben trong). Tra ve bieu thuc ASCII."""
    parts, buf = [], ""
    for ch in content:
        if ord(ch) < 128:
            buf += ch
        else:
            if buf:
                parts.append('"' + buf + '"'); buf = ""
            parts.append("ChrW(%d)" % ord(ch))
    if buf:
        parts.append('"' + buf + '"')
    return "(" + " & ".join(parts) + ")" if len(parts) > 1 else parts[0]


def convert_line(line):
    out, i, n = "", 0, len(line)
    while i < n:
        c = line[i]
        if c == "'":                        # chu thich: bo dau
            rest = unicodedata.normalize("NFD", line[i:])
            rest = "".join(x for x in rest if not unicodedata.combining(x))
            rest = rest.replace("đ", "d").replace("Đ", "D")
            out += rest.encode("ascii", "replace").decode()
            break
        if c == '"':
            j = i + 1; content = ""
            while j < n:
                if line[j] == '"':
                    if j + 1 < n and line[j + 1] == '"':
                        content += '""'; j += 2; continue
                    break
                content += line[j]; j += 1
            if j >= n:
                raise ValueError("Chuoi khong dong: " + line)
            if any(ord(x) > 127 for x in content):
                out += _expr(content)
            else:
                out += '"' + content + '"'
            i = j + 1
            continue
        out += c; i += 1
    return out


def convert_source(text):
    lines = [convert_line(l) for l in text.replace("\r\n", "\n").split("\n")]
    for k, l in enumerate(lines, 1):
        if any(ord(x) > 127 for x in l):
            raise ValueError("Con ky tu khong phai ASCII o dong %d" % k)
        if len(l) > 1000:
            raise ValueError("Dong %d qua dai (%d ky tu)" % (k, len(l)))
    return "\n".join(lines)


def lint(name, text):
    """Bat loi Excel bat ma LibreOffice bo qua: khai bao cap module sau ham dau tien; Const co ChrW."""
    seen_proc = False
    for k, l in enumerate(text.split("\n"), 1):
        s = l.strip()
        if re.match(r"(Private |Public )?Const ", s) and "ChrW(" in s:
            raise ValueError("%s dong %d: Const khong duoc chua chu co dau (ChrW): %s" % (name, k, s))
        if re.match(r"(Public |Private )?(Sub|Function|Property) ", s):
            seen_proc = True
        if seen_proc and re.match(r"(Private|Public|Dim|Const)\s+(?!Sub|Function|Property)", s) \
                and not l.startswith(" "):
            raise ValueError("%s dong %d: khai bao module nam sau ham: %s" % (name, k, s))


# ---------- 2. LibreOffice ----------
def lo_make_vba(src_xlsm, modules, tmp_out):
    import uno
    from com.sun.star.beans import PropertyValue

    def P(n, v):
        p = PropertyValue(); p.Name = n; p.Value = v; return p

    port = 2100
    prof = tempfile.mkdtemp()
    proc = subprocess.Popen(["soffice", "--headless", "--norestore",
                             "-env:UserInstallation=" + uno.systemPathToFileUrl(prof),
                             "--accept=socket,host=localhost,port=%d;urp;" % port],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        ctx = None
        for _ in range(120):
            try:
                lc = uno.getComponentContext()
                r = lc.ServiceManager.createInstanceWithContext("com.sun.star.bridge.UnoUrlResolver", lc)
                ctx = r.resolve("uno:socket,host=localhost,port=%d;urp;StarOffice.ComponentContext" % port)
                break
            except Exception:
                time.sleep(0.5)
        desk = ctx.ServiceManager.createInstanceWithContext("com.sun.star.frame.Desktop", ctx)
        doc = desk.loadComponentFromURL(uno.systemPathToFileUrl(os.path.abspath(src_xlsm)), "_blank", 0,
                                        (P("Hidden", True), P("MacroExecutionMode", 0)))
        lib = doc.BasicLibraries.getByName("VBAProject")
        for name, code in modules.items():
            full = "Rem Attribute VBA_ModuleType=VBAModule\nOption VBASupport 1\n" + code
            if lib.hasByName(name):
                lib.replaceByName(name, full)
            else:
                # module moi: phai khai bao module info thi LO moi xuat ra vbaProject.bin
                from com.sun.star.script import ModuleInfo
                mi = ModuleInfo()
                mi.ModuleType = uno.getConstantByName("com.sun.star.script.ModuleType.NORMAL")
                if not lib.hasModuleInfo(name):
                    lib.insertModuleInfo(name, mi)
                lib.insertByName(name, full)
        # chen dong vao module co san (giu nguyen phan cu): vba/<Ten>.insert, dong 1 = dong moc
        for p in sorted(glob.glob(os.path.join(HERE, "vba", "*.insert"))):
            name = os.path.splitext(os.path.basename(p))[0]
            lines = convert_source(open(p, encoding="utf-8").read()).rstrip("\n").split("\n")
            anchor, add = lines[0], "\n".join(lines[1:])
            code = lib.getByName(name)
            assert code.count(anchor + "\n") == 1, "khong thay dong moc trong " + name
            assert add not in code, "da chen roi: " + name
            lib.replaceByName(name, code.replace(anchor + "\n", anchor + "\n" + add + "\n", 1))
        # thay doan trong module co san: vba/<Ten>.replace (khoi <<< cu === moi >>>)
        for p in sorted(glob.glob(os.path.join(HERE, "vba", "*.replace"))):
            name = os.path.splitext(os.path.basename(p))[0]
            txt = open(p, encoding="utf-8").read().replace("\r\n", "\n")
            code = lib.getByName(name)
            for blk in re.findall(r"<<<\n(.*?)\n===\n(.*?)\n>>>", txt, re.S):
                cu, moi = convert_source(blk[0]), convert_source(blk[1])
                assert code.count(cu) == 1, "khong thay (hoac trung) doan can thay trong %s: %s" % (name, cu)
                code = code.replace(cu, moi, 1)
            lib.replaceByName(name, code)
        # sheet moi (Giay Nguon, codeName Sheet2): tao module tai lieu rong neu chua co
        if not lib.hasByName("Sheet2"):
            from com.sun.star.script import ModuleInfo
            mi = ModuleInfo()
            mi.ModuleType = uno.getConstantByName("com.sun.star.script.ModuleType.DOCUMENT")
            mi.ModuleObject = doc.Sheets.getByIndex(1)
            if not lib.hasModuleInfo("Sheet2"):
                lib.insertModuleInfo("Sheet2", mi)
            lib.insertByName("Sheet2", "Rem Attribute VBA_ModuleType=VBADocumentModule\nOption VBASupport 1\n")
        doc.storeToURL(uno.systemPathToFileUrl(os.path.abspath(tmp_out)),
                       (P("FilterName", "Calc MS Excel 2007 VBA XML"),))
        doc.close(True)
        try:
            desk.terminate()
        except Exception:
            pass
    finally:
        time.sleep(1)
        proc.kill()
        shutil.rmtree(prof, ignore_errors=True)


# ---------- 3. Ghep ----------
def rebuild(src_xlsm, out_xlsm, vba_bin):
    tmp = out_xlsm + ".tmp"
    with zipfile.ZipFile(src_xlsm) as zin, zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as zout:
        for it in zin.infolist():
            data = vba_bin if it.filename == "xl/vbaProject.bin" else zin.read(it.filename)
            zout.writestr(it, data)
    os.replace(tmp, out_xlsm)


def main():
    src, out = sys.argv[1], sys.argv[2]
    modules = {}
    for p in sorted(glob.glob(os.path.join(HERE, "vba", "*.bas"))):
        name = os.path.splitext(os.path.basename(p))[0]
        code = convert_source(open(p, encoding="utf-8").read())
        lint(name, code)
        modules[name] = code
        open(os.path.join(HERE, "vba", "_ascii_" + name + ".txt"), "w").write(code)
    tmpdir = tempfile.mkdtemp()
    tmp_xlsm = os.path.join(tmpdir, "lo.xlsm")
    lo_make_vba(src, modules, tmp_xlsm)
    with zipfile.ZipFile(tmp_xlsm) as z:
        vba = z.read("xl/vbaProject.bin")
    rebuild(src, out, vba)
    shutil.rmtree(tmpdir, ignore_errors=True)
    print("Da tao:", out)


if __name__ == "__main__":
    main()
