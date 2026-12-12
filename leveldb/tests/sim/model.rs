use crate::*;

pub type KvMap = BTreeMap<Vec<u8>, Vec<u8>>;
pub type Entry = (Vec<u8>, Vec<u8>);

pub fn key_step(
    view: &[Entry],
    pos: &KeyPos,
    step: &StepDesc,
) -> (Option<Entry>, Vec<Entry>, bool, KeyPos) {
    let at = |i: usize| -> (Option<Entry>, KeyPos) {
        match view.get(i) {
            Some(e) => (Some(e.clone()), KeyPos::At(e.0.clone())),
            None => (None, KeyPos::Exhausted),
        }
    };
    match step {
        StepDesc::First => {
            let (e, p) = at(0);
            (e, vec![], false, p)
        }
        StepDesc::Last => {
            let (e, p) = if view.is_empty() {
                (None, KeyPos::Exhausted)
            } else {
                at(view.len() - 1)
            };
            (e, vec![], false, p)
        }
        StepDesc::Seek(t) => {
            let i = view.partition_point(|e| e.0.as_slice() < t.as_slice());
            let (e, p) = at(i);
            (e, vec![], false, p)
        }
        StepDesc::Next(me, mb) => {
            let me = (*me).clamp(1, 4096);
            let mut idx = match pos {
                KeyPos::Exhausted => return (None, vec![], true, KeyPos::Exhausted),
                KeyPos::Before => 0,
                KeyPos::At(k) => view.partition_point(|e| e.0.as_slice() <= k.as_slice()),
            };
            let mut out: Vec<Entry> = Vec::new();
            let mut bytes = 0usize;
            let mut newpos;
            loop {
                if idx >= view.len() {
                    newpos = KeyPos::Exhausted;
                    return (None, out, true, newpos);
                }
                let e = &view[idx];
                out.push(e.clone());
                bytes += e.0.len() + e.1.len();
                newpos = KeyPos::At(e.0.clone());
                if out.len() >= me || bytes >= *mb {
                    return (None, out, false, newpos);
                }
                idx += 1;
            }
        }
        StepDesc::Prev(me, mb) => {
            let me = (*me).clamp(1, 4096);
            let start = match pos {
                KeyPos::Exhausted => return (None, vec![], true, KeyPos::Exhausted),
                KeyPos::Before => return (None, vec![], true, KeyPos::Before),
                KeyPos::At(k) => view.partition_point(|e| e.0.as_slice() < k.as_slice()) as isize,
            };
            let mut cur = start - 1;
            let mut out: Vec<Entry> = Vec::new();
            let mut bytes = 0usize;
            loop {
                if cur < 0 {
                    return (None, out, true, KeyPos::Exhausted);
                }
                let e = &view[cur as usize];
                out.push(e.clone());
                bytes += e.0.len() + e.1.len();
                let np = KeyPos::At(e.0.clone());
                if out.len() >= me || bytes >= *mb {
                    return (None, out, false, np);
                }
                cur -= 1;
            }
        }
    }
}

pub fn apply_ops(state: &KvMap, ops: &[(Vec<u8>, Option<Vec<u8>>)]) -> KvMap {
    let mut next = state.clone();
    for (k, v) in ops {
        match v {
            Some(v) => {
                next.insert(k.clone(), v.clone());
            }
            None => {
                next.remove(k);
            }
        }
    }
    next
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum CmpKind {
    Bytewise,
    Reverse,
    Shortlex,
    Fold,
}

pub fn ck_cmp(ck: CmpKind, a: &[u8], b: &[u8]) -> Ordering {
    match ck {
        CmpKind::Bytewise => a.cmp(b),
        CmpKind::Reverse => b.cmp(a),
        CmpKind::Shortlex => a.len().cmp(&b.len()).then_with(|| a.cmp(b)),
        CmpKind::Fold => a.to_ascii_lowercase().cmp(&b.to_ascii_lowercase()),
    }
}

pub struct ScenarioComparator(pub CmpKind);

impl Comparator for ScenarioComparator {
    fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        ck_cmp(self.0, a, b)
    }
    fn separator(&self, from: &[u8], to: &[u8]) -> Vec<u8> {
        if self.0 == CmpKind::Shortlex && from.len() + 1 < to.len() {
            let mut v = from.to_vec();
            v.push(0);
            return v;
        }
        from.to_vec()
    }
    fn successor(&self, key: &[u8]) -> Vec<u8> {
        if self.0 == CmpKind::Shortlex {
            let mut v = key.to_vec();
            v.push(0xff);
            return v;
        }
        key.to_vec()
    }
    fn name(&self) -> &'static str {
        match self.0 {
            CmpKind::Bytewise => "leveldb.BytewiseComparator",
            CmpKind::Reverse => "sim2.reverse-bytewise",
            CmpKind::Shortlex => "sim2.shortlex",
            CmpKind::Fold => "sim2.ascii-fold",
        }
    }
}

pub fn with_cmp(o: Options, ck: CmpKind) -> Options {
    if ck == CmpKind::Bytewise {
        o
    } else {
        o.comparator(ScenarioComparator(ck))
    }
}

#[derive(Clone, Debug)]
pub struct Model {
    pub ck: CmpKind,
    pub v: Vec<Entry>,
}

pub type Ops = Vec<(Vec<u8>, Option<Vec<u8>>)>;

impl Model {
    pub fn new(ck: CmpKind) -> Model {
        Model { ck, v: Vec::new() }
    }
    pub fn find(&self, k: &[u8]) -> Result<usize, usize> {
        self.v.binary_search_by(|e| ck_cmp(self.ck, &e.0, k))
    }
    pub fn get(&self, k: &[u8]) -> Option<&Vec<u8>> {
        self.find(k).ok().map(|i| &self.v[i].1)
    }
    pub fn apply(&mut self, ops: &Ops) {
        for (k, v) in ops {
            match (v, self.find(k)) {
                (Some(v), Ok(i)) => self.v[i] = (k.clone(), v.clone()),
                (Some(v), Err(i)) => self.v.insert(i, (k.clone(), v.clone())),
                (None, Ok(i)) => {
                    self.v.remove(i);
                }
                (None, Err(_)) => {}
            }
        }
    }
    pub fn view(&self, lo: &Bound<Vec<u8>>, up: &Bound<Vec<u8>>) -> Vec<Entry> {
        self.v
            .iter()
            .filter(|e| {
                let above = match lo {
                    Bound::Included(l) => ck_cmp(self.ck, &e.0, l) != Ordering::Less,
                    Bound::Excluded(l) => ck_cmp(self.ck, &e.0, l) == Ordering::Greater,
                    Bound::Unbounded => true,
                };
                let below = match up {
                    Bound::Included(u) => ck_cmp(self.ck, &e.0, u) != Ordering::Greater,
                    Bound::Excluded(u) => ck_cmp(self.ck, &e.0, u) == Ordering::Less,
                    Bound::Unbounded => true,
                };
                above && below
            })
            .cloned()
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum IndexPos {
    Before,
    At(usize),
    Exhausted,
}

pub type StepOut = (Option<Entry>, Vec<Entry>, bool, IndexPos);

pub fn index_step(ck: CmpKind, view: &[Entry], pos: &IndexPos, step: &StepDesc) -> StepOut {
    let at = |i: usize| -> (Option<Entry>, IndexPos) {
        match view.get(i) {
            Some(e) => (Some(e.clone()), IndexPos::At(i)),
            None => (None, IndexPos::Exhausted),
        }
    };
    match step {
        StepDesc::First => {
            let (e, p) = at(0);
            (e, vec![], false, p)
        }
        StepDesc::Last => {
            let (e, p) = if view.is_empty() {
                (None, IndexPos::Exhausted)
            } else {
                at(view.len() - 1)
            };
            (e, vec![], false, p)
        }
        StepDesc::Seek(t) => {
            let i = view.partition_point(|e| ck_cmp(ck, &e.0, t) == Ordering::Less);
            let (e, p) = at(i);
            (e, vec![], false, p)
        }
        StepDesc::Next(me, mb) => {
            let me = (*me).clamp(1, 4096);
            let mut idx = match pos {
                IndexPos::Exhausted => return (None, vec![], true, IndexPos::Exhausted),
                IndexPos::Before => 0,
                IndexPos::At(i) => i + 1,
            };
            let mut out = Vec::new();
            let mut bytes = 0usize;
            loop {
                if idx >= view.len() {
                    return (None, out, true, IndexPos::Exhausted);
                }
                let e = &view[idx];
                out.push(e.clone());
                bytes += e.0.len() + e.1.len();
                if out.len() >= me || bytes >= *mb {
                    return (None, out, false, IndexPos::At(idx));
                }
                idx += 1;
            }
        }
        StepDesc::Prev(me, mb) => {
            let me = (*me).clamp(1, 4096);
            let start = match pos {
                IndexPos::Exhausted => return (None, vec![], true, IndexPos::Exhausted),
                IndexPos::Before => return (None, vec![], true, IndexPos::Before),
                IndexPos::At(i) => *i as isize,
            };
            let mut cur = start - 1;
            let mut out = Vec::new();
            let mut bytes = 0usize;
            loop {
                if cur < 0 {
                    return (None, out, true, IndexPos::Exhausted);
                }
                let e = &view[cur as usize];
                out.push(e.clone());
                bytes += e.0.len() + e.1.len();
                if out.len() >= me || bytes >= *mb {
                    return (None, out, false, IndexPos::At(cur as usize));
                }
                cur -= 1;
            }
        }
    }
}
