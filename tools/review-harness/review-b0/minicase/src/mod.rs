#[cfg(feature = "f1")]
pub fn gated() -> u32 { 1 }
pub fn plain() -> u32 { 2 }

macro_rules! macro_a { () => { 1 } }
pub fn call_a() -> u32 { macro_a!() }
macro_rules! macro_b { () => { call_a() } }
pub fn call_b() -> u32 { macro_b!() }

pub struct Foo<T>(pub T);
impl Foo<u32> {
    pub fn val(&self) -> u32 { 1 }
}
impl Foo<i64> {
    pub fn val(&self) -> u32 { 2 }
}

pub struct Bar<T>(pub T);
impl Bar<u8> {
    pub fn peek(&self) -> u32 { 7 }
}
impl Bar<i8> {
    pub fn peek(&self) -> u32 { 8 }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn val_u32() { assert_eq!(Foo(0u32).val(), 1); }
    #[test]
    fn val_i64() { assert_eq!(Foo(0i64).val(), 2); }
    #[test]
    fn plain_ok() { assert_eq!(plain(), 2); }
}
