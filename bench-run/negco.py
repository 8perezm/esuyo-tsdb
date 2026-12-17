import pathlib, sys
root = pathlib.Path(sys.argv[1])
# 1) mod.rs: replicated tx dict selection back to live preintern
p = root / "src/sql/mod.rs"
s = p.read_text()
old = """            if self.replication().is_some() {
                self.explicit_tx_staged_snapshot(sid)
                    .unwrap_or_else(|| self.symbol_snapshot())
            } else {"""
new = """            if self.replication().is_some() {
                // NEGATIVE CONTROL: bug re-introduced (live preintern)
                self.explicit_tx_preintern_staged(sid);
                self.symbol_snapshot()
            } else {"""
assert old in s, "mod.rs anchor"
p.write_text(s.replace(old, new))
# 2) explicit_tx.rs: dict_ids always None (exec sites fall back to live intern)
p = root / "src/sql/explicit_tx.rs"
s = p.read_text()
old = """        let ColumnData::SymbolStr(strings) = values else {
            return Ok(None);
        };"""
new = """        let ColumnData::SymbolStr(strings) = values else {
            return Ok(None);
        };
        let _ = strings;
        return Ok(None); // NEGATIVE CONTROL: live intern restored at call sites"""
assert old in s, "dict_ids anchor"
s = s.replace(old, new)
# 3) staged_columns_to_mem: disable arena path
old = """        if self.replication().is_some() {
            let sid = crate::sql::sequences::current_session_id();"""
new = """        if false {
            // NEGATIVE CONTROL: arena path disabled
            let sid = crate::sql::sequences::current_session_id();"""
assert old in s, "staged_columns anchor"
s = s.replace(old, new)
p.write_text(s)
print("negco patch applied")
