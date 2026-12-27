# Only moves code: a function that no query calls, behind a check that is never true.
import sys
p = 'crates/kvist-sql/src/executor.rs'
s = open(p).read()
a = "impl Session {\n"
f = a + '''    #[inline(never)]
    pub fn only_moves_code(&self, n: u64) -> String {
        let mut out = String::new();
        for i in 0..n {
            out += &format!("{i} {:?} {}", self.view_depth.get(), n.wrapping_mul(i));
            if out.len() > 1000 { out.clear(); }
        }
        out
    }

'''
c = "                if let Some(found) = self.exec_merged(sel, params, ctes, order_by, limit_hint)? {
"
assert s.count(a) >= 1 and s.count(c) == 1
s = s.replace(a, f, 1).replace(c, "                if self.view_depth.get() == usize::MAX {
                    eprintln!("{}", self.only_moves_code(7));
                }
" + c)
open(p, 'w').write(s)
