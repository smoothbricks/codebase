extern int *__error(void);
extern int proc_listpgrppids(int pgid, void *buf, int bytes);
extern int proc_listchildpids(int ppid, void *buf, int bytes);
extern int proc_pidinfo(int pid, int flavor, unsigned long long arg, void *buf, int bytes);

int lp_list_pgrp(int pgid, void *buf, int bytes, int *out_errno) {
  *__error() = 0;
  int n = proc_listpgrppids(pgid, buf, bytes);
  *out_errno = *__error();
  return n;
}

int lp_list_child(int ppid, void *buf, int bytes, int *out_errno) {
  *__error() = 0;
  int n = proc_listchildpids(ppid, buf, bytes);
  *out_errno = *__error();
  return n;
}

int lp_pidinfo(int pid, int flavor, unsigned long long arg, void *buf, int bytes, int *out_errno) {
  *__error() = 0;
  int n = proc_pidinfo(pid, flavor, arg, buf, bytes);
  *out_errno = *__error();
  return n;
}
