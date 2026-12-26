/* Copyright 2026 Zed Industries, Inc. Apache-2.0 license.
**
** Two guards that keep the SQL of an application from ending the process.
**
** SQLite takes this file in through its option SQLITE_CUSTOM_INCLUDE, which
** .cargo/config.toml sets. sqlite3.c itself stays the one of libsqlite3-sys.
** After a change here raise the number in the name of the symbol below and in
** crates/ltx/src/sql_stack.rs: cargo does not see that this file has changed.
*/
#define CELLD_SQLITE_GUARD celld_sqlite_guard_v3_see_docs_building_md

/* 1. Statements inside a statement.
**
** A virtual table runs statements of its own, and a trigger or a view on its
** shadow tables can lead back to it. SQLite bounds the depth of triggers and
** of views, but not of this: it ran until the stack ended.
**
** The guard asks before each statement inside another one whether enough of
** the stack is left, and interrupts if not. Then nothing of the transaction
** may stay: vec0 leaves half a row in it after an ordinary error of the inner
** statement. The interrupt alone does not see to that. SQLite undoes the whole
** transaction for it only if the statement that it meets can write. The stack
** can get short at a SELECT as well, and the virtual table makes an ordinary
** error of that, or none at all.
**
** So the outermost statement ends what is left, when no other one runs inside
** it any more: it fails, whatever it was about to say, and a transaction that
** is still open is undone. Outside of a transaction it would commit by itself
** before that, so until then the hook of the commit says no.
**
** sqlite3_interrupt() holds for as long as a cursor is open anywhere on the
** connection, and healthy statements would fail. So the outermost statement
** takes it back too. It also gets the text of the error, which the virtual
** table has often replaced by its own.
**
** sqlite3Step has one definition, `(Vdbe *p)`, and one call, `(v)`. The first
** word of the argument tells them apart. */
#define sqlite3Step(ARG) CELLD_STEP_##ARG)
#define CELLD_STEP_v celldStep(v
#define CELLD_STEP_Vdbe                                                        \
  sqlite3StepUnguarded(Vdbe *p);                                               \
  static int (*celldStackIsShort)(void) = 0;                                   \
  static const char *celldTooDeep = 0;                                         \
  static _Thread_local sqlite3 *celldInterrupted = 0;                          \
  static _Thread_local int (*celldCommitHook)(void*) = 0;                      \
  static _Thread_local void *celldCommitArg = 0;                               \
  static int celldNoCommit(void *pArg){ (void)pArg; return 1; }                \
  void CELLD_SQLITE_GUARD(int (*xShort)(void), const char *zError){            \
    __atomic_store_n(&celldTooDeep, zError, __ATOMIC_RELEASE);                 \
    __atomic_store_n(&celldStackIsShort, xShort, __ATOMIC_RELEASE);            \
  }                                                                            \
  static int celldStep(Vdbe *p){                                               \
    sqlite3 *db = p->db;                                                       \
    int rc;                                                                    \
    if( db->nVdbeExec>0 ){                                                     \
      int (*xShort)(void) =                                                    \
        __atomic_load_n(&celldStackIsShort, __ATOMIC_ACQUIRE);                 \
      if( xShort && xShort() ){                                                \
        if( celldInterrupted!=db ){                                            \
          celldInterrupted = db;                                               \
          celldCommitHook = db->xCommitCallback;                               \
          celldCommitArg = db->pCommitArg;                                     \
          db->xCommitCallback = celldNoCommit;                                 \
        }                                                                      \
        sqlite3_interrupt(db);                                                 \
      }                                                                        \
      return sqlite3StepUnguarded(p);                                          \
    }                                                                          \
    rc = sqlite3StepUnguarded(p);                                              \
    if( celldInterrupted==db ){                                                \
      celldInterrupted = 0;                                                    \
      db->xCommitCallback = celldCommitHook;                                   \
      db->pCommitArg = celldCommitArg;                                         \
      AtomicStore(&db->u1.isInterrupted, 0);                                   \
      if( rc==SQLITE_ROW ){                                                    \
        p->rc = SQLITE_INTERRUPT;                                              \
        sqlite3VdbeHalt(p);                                                    \
        p->pResultRow = 0;                                                     \
      }                                                                        \
      if( db->autoCommit==0 ){                                                 \
        sqlite3RollbackAll(db, SQLITE_ABORT_ROLLBACK);                         \
        sqlite3CloseSavepoints(db);                                            \
        db->autoCommit = 1;                                                    \
      }                                                                        \
      p->rc = rc = SQLITE_INTERRUPT;                                           \
      sqlite3VdbeError(p, "%s", celldTooDeep);                                 \
      sqlite3ErrorWithMsg(db, rc, "%s", celldTooDeep);                         \
    }                                                                          \
    return rc;                                                                 \
  }                                                                            \
  static int sqlite3StepUnguarded(Vdbe

/* 2. A write to FTS5 that writes again.
**
** FTS5 collects new terms in memory. When SQLite opens a savepoint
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
*/

/* Each macro turns the definition of a method into: the original under
** another name, and the method that asks first. The table of methods names
** them without a bracket, so it gets the second. */
#define fts5SavepointMethod(TAB, LEVEL)                                        \
  fts5SavepointUnguarded(TAB, LEVEL);                                          \
  _Static_assert(SQLITE_VERSION_NUMBER==3054001,                               \
    "celld_sqlite_guard.h is not tested with this SQLite: change the number, " \
    "and read docs/building.md for the tests to run");                         \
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
