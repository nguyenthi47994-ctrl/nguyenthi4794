# -*- coding: utf-8 -*-
import re, sys
def to_ascii_source(text):
    """Thay ky tu khong phai ASCII trong chuoi literal bang \\uXXXX; kiem tra phai nam trong VN(...)."""
    out=[]; problems=[]
    for ln_no,line in enumerate(text.split('\n'),1):
        res=[]; i=0; n=len(line); in_str=False; str_start=0
        while i<n:
            ch=line[i]
            if not in_str:
                if ch=="'" :   # comment
                    cm=line[i:]
                    if any(ord(c)>127 for c in cm): problems.append((ln_no,'comment non-ascii'))
                    res.append(cm); i=n; break
                if ch=='"':
                    in_str=True; str_start=len(res); res.append(ch)
                else:
                    if ord(ch)>127: problems.append((ln_no,'non-ascii outside string'))
                    res.append(ch)
            else:
                if ch=='"':
                    if i+1<n and line[i+1]=='"': res.append('""'); i+=2; continue
                    in_str=False; res.append(ch)
                    lit=''.join(res[str_start:])
                    if any(ord(c)>127 for c in lit):
                        pre=''.join(res[:str_start]).rstrip()
                        if not pre.endswith('VN('): problems.append((ln_no,'non-ascii literal not in VN(): '+lit[:40]))
                else:
                    if ord(ch)>127:
                        cp=ord(ch)
                        assert cp<0x10000
                        res.append('\\u%04x'%cp)
                    else: res.append(ch)
            i+=1
        out.append(''.join(res))
    return '\n'.join(out), problems

def lint(code, name):
    errs=[]
    lines=code.split('\n')
    # continuation + length
    cont=0
    for n,l in enumerate(lines,1):
        if len(l)>1000: errs.append((n,'line too long %d'%len(l)))
        if l.rstrip().endswith(' _'):
            cont+=1
            if cont>24: errs.append((n,'too many continuations'))
        else: cont=0
    # procedures
    procs=[]; cur=None
    pat_open=re.compile(r'^\s*(Public |Private )?(Sub|Function)\s+(\w+)')
    stack=[]
    labels={}; gotos={}
    declared=set(); cur_params=set()
    module_vars=set(re.findall(r'^\s*(?:Private|Public|Dim)\s+(\w+)\s+As', code, re.M))
    module_vars |= set(re.findall(r'^\s*(?:Private|Public)\s+Const\s+(\w+)', code, re.M))
    known=set(['Sheet1','Sheet2','Sheet3','Sheet4','Sheet5','Sheet6','Sheet7','Sheet8','Application','ThisWorkbook','ActiveSheet','Err','Workbooks','Worksheets','Debug','True','False','Nothing','Empty','Null'])
    procs_all=set(re.findall(r'^\s*(?:Public |Private )?(?:Sub|Function)\s+(\w+)',code,re.M))
    for n,l in enumerate(lines,1):
        s=l.strip()
        if not s or s.startswith("'"): continue
        s_nocomment=re.sub(r'"(?:[^"]|"")*"','""',s)
        s_nocomment=s_nocomment.split("'")[0].strip()
        m=pat_open.match(s_nocomment)
        if m and not s_nocomment.startswith('End '):
            if cur: errs.append((n,'nested proc'))
            cur=m.group(3); stack=[]; declared=set(); labels={}; gotos={}
            # params
            par=re.search(r'\((.*)\)',s_nocomment)
            if par:
                for p in par.group(1).split(','):
                    mm=re.search(r'(\w+)\s*(?:As|\)|$)',p.strip().replace('ByVal ','').replace('ByRef ','').replace('Optional ',''))
                    if mm: declared.add(mm.group(1))
            if m.group(2)=='Function': declared.add(cur)
            stack.append(('proc',m.group(2),n))
            continue
        if re.match(r'^End (Sub|Function)$',s_nocomment):
            if not stack or stack[-1][0]!='proc': errs.append((n,'End Sub without open'))
            else:
                stack.pop()
                for g,ln in gotos.items():
                    if g not in labels: errs.append((ln,'label missing: '+g))
            cur=None; continue
        if cur is None: continue
        # Dim
        if s_nocomment.startswith('Dim '):
            for part in s_nocomment[4:].split(','):
                mm=re.match(r'\s*(\w+)',part); 
                if mm: declared.add(mm.group(1))
            continue
        lab=re.match(r'^(\w+):$',s_nocomment)
        if lab: labels[lab.group(1)]=n; continue
        for g in re.findall(r'\b(?:GoTo|Resume)\s+(\w+)',s_nocomment):
            if g not in ('Next',) : gotos.setdefault(g,n)
        # If block
        if re.match(r'^If\b.*\bThen$',s_nocomment): stack.append(('if',n))
        elif re.match(r'^ElseIf\b.*\bThen$',s_nocomment) or s_nocomment=='Else':
            if not stack or stack[-1][0]!='if': errs.append((n,'Else without If'))
        elif s_nocomment=='End If':
            if not stack or stack[-1][0]!='if': errs.append((n,'End If mismatch'))
            else: stack.pop()
        elif re.match(r'^For\b',s_nocomment):
            stack.append(('for',n))
            mm=re.match(r'^For (?:Each )?(\w+)',s_nocomment)
            if mm and mm.group(1) not in declared and mm.group(1) not in module_vars: errs.append((n,'undeclared loop var '+mm.group(1)))
        elif re.match(r'^Next\b',s_nocomment):
            if not stack or stack[-1][0]!='for': errs.append((n,'Next mismatch'))
            else: stack.pop()
        elif re.match(r'^Do\b',s_nocomment): stack.append(('do',n))
        elif re.match(r'^Loop\b',s_nocomment):
            if not stack or stack[-1][0]!='do': errs.append((n,'Loop mismatch'))
            else: stack.pop()
        elif re.match(r'^With\b',s_nocomment): stack.append(('with',n))
        elif s_nocomment=='End With':
            if not stack or stack[-1][0]!='with': errs.append((n,'End With mismatch'))
            else: stack.pop()
        elif re.match(r'^Select Case\b',s_nocomment): stack.append(('sel',n))
        elif s_nocomment=='End Select':
            if not stack or stack[-1][0]!='sel': errs.append((n,'End Select mismatch'))
            else: stack.pop()
        # single-line If must contain Then with statement -> ok
        # assignment LHS undeclared
        mm=re.match(r'^(?:Set\s+)?(\w+)(?:\([^=]*\))?\s*=\s*[^=]',s_nocomment)
        if mm and not s_nocomment.startswith(('If ','ElseIf','For ','Const ')):
            v=mm.group(1)
            if v not in declared and v not in module_vars and v not in known and v not in procs_all:
                errs.append((n,'assign to undeclared: '+v))
        # single-line "If cond Then x = y"
        mm=re.match(r'^If\b.*\bThen\s+(?:Set\s+)?(\w+)\s*=\s*[^=]',s_nocomment)
        if mm:
            v=mm.group(1)
            if v not in declared and v not in module_vars and v not in known and v not in procs_all:
                errs.append((n,'assign (inline If) undeclared: '+v))
    if stack: errs.append((0,'unclosed blocks: %s'%stack))
    return errs

if __name__=='__main__':
    for f in sys.argv[1:]:
        t=open(f,encoding='utf8').read().replace('\r\n','\n')
        asc,prob=to_ascii_source(t)
        errs=lint(asc,f)
        print(f,'problems',prob,'lint',errs)
