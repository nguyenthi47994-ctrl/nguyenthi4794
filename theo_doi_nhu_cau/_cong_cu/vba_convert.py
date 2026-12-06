"""Đổi chữ có dấu trong chuỗi VBA thành ChrW() để không bị lỗi bảng mã. Kiểm tra lỗi hay gặp."""
import sys,re
def convert(src):
    out=[]
    for ln,line in enumerate(src.split("\n"),1):
        res=[];i=0;instr=False;buf=""
        while i<len(line):
            ch=line[i]
            if not instr:
                if ch=='"': instr=True; buf=""
                elif ch=="'":
                    rest=line[i:]
                    assert all(ord(c)<128 for c in rest),f"dòng {ln}: chú thích có dấu"
                    res.append(rest); i=len(line); break
                else:
                    assert ord(ch)<128,f"dòng {ln}: ký tự lạ ngoài chuỗi"
                    res.append(ch)
            else:
                if ch=='"':
                    if i+1<len(line) and line[i+1]=='"': buf+='""'; i+=1
                    else:
                        instr=False
                        if all(ord(c)<128 for c in buf): res.append('"'+buf+'"')
                        else:
                            parts=[];cur=""
                            for c in buf:
                                if ord(c)<128: cur+=c
                                else:
                                    if cur: parts.append('"'+cur+'"'); cur=""
                                    parts.append(f"ChrW({ord(c)})")
                            if cur: parts.append('"'+cur+'"')
                            res.append(" & ".join(parts))
                else: buf+=ch
            i+=1
        assert not instr,f"dòng {ln}: chuỗi không đóng"
        o="".join(res); assert len(o)<900,f"dòng {ln}: quá dài {len(o)}"
        out.append(o)
    return "\n".join(out)
def lint(code):
    code=re.sub(r" _\n\s*"," ",code)
    lines=code.split("\n"); seen_proc=False
    for n,l in enumerate(lines,1):
        s=l.strip()
        if re.match(r"(Public |Private )?(Sub|Function) ",s): seen_proc=True
        if seen_proc and re.match(r"(Private|Public) Const |Dim .*Module",s) and not s.startswith("Dim"): raise SystemExit(f"dòng {n}: khai báo module sau Sub: {s}")
    assert code.count("\n")>10
    # đếm cặp Sub/If
    import collections
    c=collections.Counter()
    for l in lines:
        s=l.strip()
        if re.match(r"(Public |Private )?Sub ",s): c["sub"]+=1
        if s.startswith("End Sub"): c["esub"]+=1
        if re.match(r"(Public |Private )?Function ",s): c["fn"]+=1
        if s.startswith("End Function"): c["efn"]+=1
        if re.match(r"If .* Then$",s): c["if"]+=1
        if s=="End If": c["eif"]+=1
        if re.match(r"For ",s): c["for"]+=1
        if re.match(r"Next( |$)",s): c["next"]+=1
    assert c["sub"]==c["esub"] and c["fn"]==c["efn"] and c["if"]==c["eif"] and c["for"]==c["next"],dict(c)
if __name__=="__main__":
    s=open(sys.argv[1],encoding="utf-8").read().replace("\r\n","\n")
    o=convert(s); lint(o); open(sys.argv[2],"w",encoding="utf-8").write(o); print("ok",len(o.split("\n")),"dòng")
