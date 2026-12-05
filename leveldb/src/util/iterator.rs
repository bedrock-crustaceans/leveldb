use crate::util::error::Result;

pub(crate) trait LdbIterator {
    fn advance(&mut self) -> bool;
    fn current_entry(&self) -> Option<(&[u8], &[u8])>;
    fn seek(&mut self, key: &[u8]);
    fn reset(&mut self);
    fn valid(&self) -> bool;
    fn prev(&mut self) -> bool;

    fn seek_to_last(&mut self);

    fn current(&self) -> Option<(Vec<u8>, Vec<u8>)> {
        self.current_entry()
            .map(|(key, value)| (key.to_vec(), value.to_vec()))
    }

    fn key(&self) -> Option<&[u8]> {
        self.current_entry().map(|(key, _)| key)
    }

    fn value(&self) -> Option<&[u8]> {
        self.current_entry().map(|(_, value)| value)
    }

    fn status(&self) -> Result<()> {
        Ok(())
    }

    fn next(&mut self) -> Option<(Vec<u8>, Vec<u8>)> {
        if !self.advance() {
            return None;
        }
        self.current()
    }

    #[cfg(test)]
    fn seek_to_first(&mut self) {
        self.reset();
        self.advance();
    }
}

impl LdbIterator for Box<dyn LdbIterator + Send> {
    fn advance(&mut self) -> bool {
        self.as_mut().advance()
    }
    fn current_entry(&self) -> Option<(&[u8], &[u8])> {
        self.as_ref().current_entry()
    }
    fn seek(&mut self, key: &[u8]) {
        self.as_mut().seek(key);
    }
    fn reset(&mut self) {
        self.as_mut().reset();
    }
    fn valid(&self) -> bool {
        self.as_ref().valid()
    }
    fn prev(&mut self) -> bool {
        self.as_mut().prev()
    }
    fn seek_to_last(&mut self) {
        self.as_mut().seek_to_last();
    }
    #[cfg(test)]
    fn seek_to_first(&mut self) {
        self.as_mut().seek_to_first();
    }
    fn status(&self) -> Result<()> {
        self.as_ref().status()
    }
}
