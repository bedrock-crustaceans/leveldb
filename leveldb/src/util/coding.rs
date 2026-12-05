use integer_encoding::VarInt;

pub(crate) fn put_varint<V: VarInt>(dst: &mut Vec<u8>, value: V) {
    let mut buf = [0u8; 10];
    let len = value.encode_var(&mut buf);
    dst.extend_from_slice(buf.get(..len).unwrap_or_default());
}
