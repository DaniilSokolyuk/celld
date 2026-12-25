/* Copyright 2026 Zed Industries, Inc. Apache-2.0 license.
**
** Keeps a write to an FTS5 table from ending the process, and its index whole.
**
** SQLite takes this file in through its option SQLITE_CUSTOM_INCLUDE, which
** .cargo/config.toml sets. sqlite3.c itself stays the one of libsqlite3-sys.
**
** The harm. FTS5 collects new terms in memory. When SQLite opens a savepoint
** it tells each virtual table (xSavepoint), and FTS5 then writes the terms to
** its shadow table f_data. With a trigger, an index or a foreign key on f_data
** that write can fail half way, so it opens a savepoint of its own, and FTS5
** writes again: until the stack ends. xRelease has the same circle.
**
** The guard. A savepoint of a statement that FTS5 itself runs on the index of
** a table is none of that table's business: its three methods do nothing then.
** pzErrmsg is set while the table is in xUpdate, for its other statements;
** SQLite 3.55 asks the same in xSavepoint.
**
** That alone loses rows from the index without an error. SQLite counts a new
** savepoint (db->nStatement) before the pager opens it. The write of FTS5
** would open both, the outer one before the terms are written, and when the
** outer statement fails its rollback takes them back, while FTS5 has forgotten
** them. So the terms are written at the depth before the new savepoint.
**
** After a change here raise the number in the name of the symbol below and in
** crates/ltx/src/lib.rs: cargo does not see that this file has changed.
*/
#define CELLD_FTS5_GUARD celld_fts5_guard_v1_see_docs_building_md

/* Each macro turns the definition of a method into: the original under
** another name, and the method that asks first. The table of methods names
** them without a bracket, so it gets the second. */
#define fts5SavepointMethod(TAB, LEVEL)                                        \
  fts5SavepointUnguarded(TAB, LEVEL);                                          \
  _Static_assert(SQLITE_VERSION_NUMBER==3054001,                               \
    "celld_fts5_guard.h is not tested with this SQLite: change the number, "   \
    "run cargo test -p celld fts5, and read docs/building.md");                \
  const int CELLD_FTS5_GUARD = 1;                                              \
  static int fts5WritesItself(sqlite3_vtab *pVtab){                            \
    Fts5Table *pTab = (Fts5Table*)pVtab;                                       \
    Fts5Index *p = pTab->pIndex;                                               \
    return pTab->pConfig->pzErrmsg!=0                                          \
        || sqlite3_stmt_busy(p->pWriter) || sqlite3_stmt_busy(p->pDeleter)     \
        || sqlite3_stmt_busy(p->pIdxWriter)                                    \
        || sqlite3_stmt_busy(p->pIdxDeleter)                                   \
        || sqlite3_stmt_busy(p->pDeleteFromIdx);                               \
  }                                                                            \
  static int fts5SavepointMethod(TAB, LEVEL){                                  \
    sqlite3 *db = ((Fts5Table*)pVtab)->pConfig->db;                            \
    int nNew = db->nSavepoint + db->nStatement - iSavepoint;                   \
    int rc;                                                                    \
    if( fts5WritesItself(pVtab) ) return SQLITE_OK;                            \
    db->nStatement -= nNew;                                                    \
    rc = fts5SavepointUnguarded(pVtab, iSavepoint);                            \
    db->nStatement += nNew;                                                    \
    return rc;                                                                 \
  }                                                                            \
  static int fts5SavepointUnguarded(TAB, LEVEL)

#define fts5ReleaseMethod(TAB, LEVEL)                                          \
  fts5ReleaseUnguarded(TAB, LEVEL);                                            \
  static int fts5ReleaseMethod(TAB, LEVEL){                                    \
    if( fts5WritesItself(pVtab) ) return SQLITE_OK;                            \
    return fts5ReleaseUnguarded(pVtab, iSavepoint);                            \
  }                                                                            \
  static int fts5ReleaseUnguarded(TAB, LEVEL)

#define fts5RollbackToMethod(TAB, LEVEL)                                       \
  fts5RollbackToUnguarded(TAB, LEVEL);                                         \
  static int fts5RollbackToMethod(TAB, LEVEL){                                 \
    if( fts5WritesItself(pVtab) ) return SQLITE_OK;                            \
    return fts5RollbackToUnguarded(pVtab, iSavepoint);                         \
  }                                                                            \
  static int fts5RollbackToUnguarded(TAB, LEVEL)
