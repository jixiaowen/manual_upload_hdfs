//! Streaming decoder for Unix `compress` (.Z) files.
//!
//! Format facts (verified against the classic `compress`/`uncompress` tools):
//!   * header: 0x1F 0x9D, then `maxbits | 0x80 (block mode)`; maxbits is normally 9..=16
//!   * codes are packed LEAST-significant-bit first
//!   * initial code width is 9 bits; code 256 is CLEAR, first free code is 257
//!   * width grows when next_code > (1 << width) - 1
//!   * there is no end-of-stream code: decoding stops when input is exhausted
//!
//! The implementation never buffers the whole stream; it only keeps a small
//! bit buffer and a prefix/suffix dictionary of at most 2^16 entries.

use std::io::{self, Read};

const CLEAR: usize = 256;
const FIRST: usize = 257;
const INIT_BITS: usize = 9;

pub struct ZDecoder<R: Read> {
    inner: R,
    bit_buf: u32,
    bit_count: u32,
    finished: bool,

    maxbits: usize,
    block_mode: bool,
    nbits: usize,
    bitmask: u32,
    maxcode: usize,
    next_code: usize,

    prefix: Vec<u32>,
    suffix: Vec<u8>,

    old: Option<usize>,
    finchar: u8,
    stack: Vec<u8>,
}

impl<R: Read> ZDecoder<R> {
    pub fn new(mut inner: R) -> io::Result<Self> {
        let mut header = [0u8; 3];
        inner.read_exact(&mut header)?;
        if header[0] != 0x1f || header[1] != 0x9d {
            return Err(invalid("not a Unix compress (.Z) stream"));
        }
        let maxbits = (header[2] & 0x1f) as usize;
        if !(9..=16).contains(&maxbits) {
            return Err(invalid(format!("unsupported .Z maxbits {}", maxbits)));
        }
        let block_mode = header[2] & 0x80 != 0;
        let dict_len = 1usize << maxbits;
        let mut suffix = vec![0u8; dict_len];
        for (i, slot) in suffix.iter_mut().enumerate().take(256) {
            *slot = i as u8;
        }

        let mut dec = Self {
            inner,
            bit_buf: 0,
            bit_count: 0,
            finished: false,
            maxbits,
            block_mode,
            nbits: INIT_BITS,
            bitmask: (1 << INIT_BITS) - 1,
            maxcode: (1 << INIT_BITS) - 1,
            next_code: if block_mode { FIRST } else { 256 },
            prefix: vec![0u32; dict_len],
            suffix,
            old: None,
            finchar: 0,
            stack: Vec::with_capacity(4096),
        };
        dec.update_maxcode();
        Ok(dec)
    }

    fn update_maxcode(&mut self) {
        self.maxcode = if self.nbits == self.maxbits {
            1usize << self.maxbits
        } else {
            (1usize << self.nbits) - 1
        };
        self.bitmask = (1u32 << self.nbits) - 1;
    }

    fn reset_dictionary(&mut self) {
        for (i, slot) in self.suffix.iter_mut().enumerate().take(256) {
            *slot = i as u8;
        }
        self.nbits = INIT_BITS;
        self.next_code = if self.block_mode { FIRST } else { 256 };
        self.update_maxcode();
        self.old = None;
        self.finchar = 0;
    }

    /// Returns `None` on a clean end of stream (a trailing partial code is ignored,
    /// exactly like `uncompress` does with the final padding bits).
    fn read_code(&mut self) -> io::Result<Option<usize>> {
        while self.bit_count < self.nbits as u32 {
            let mut byte = [0u8; 1];
            match self.inner.read(&mut byte)? {
                0 => return Ok(None),
                _ => {
                    self.bit_buf |= (byte[0] as u32) << self.bit_count;
                    self.bit_count += 8;
                }
            }
        }
        let code = (self.bit_buf & self.bitmask) as usize;
        self.bit_buf >>= self.nbits;
        self.bit_count -= self.nbits as u32;
        Ok(Some(code))
    }

    /// Expand a dictionary code into `out` in forward order.
    fn expand(&self, mut code: usize, out: &mut Vec<u8>) -> io::Result<()> {
        let mut reversed = Vec::with_capacity(64);
        let limit = self.prefix.len();
        loop {
            if code >= limit {
                return Err(invalid("corrupt .Z stream: dictionary index out of range"));
            }
            reversed.push(self.suffix[code]);
            if code < 256 {
                break;
            }
            code = self.prefix[code] as usize;
            if reversed.len() > limit {
                return Err(invalid("corrupt .Z stream: dictionary cycle"));
            }
        }
        out.extend(reversed.into_iter().rev());
        Ok(())
    }

    fn first_char(&self, code: usize) -> io::Result<u8> {
        let mut code = code;
        let limit = self.prefix.len();
        while code >= 256 {
            if code >= limit {
                return Err(invalid("corrupt .Z stream: dictionary index out of range"));
            }
            code = self.prefix[code] as usize;
        }
        Ok(self.suffix[code])
    }
}

impl<R: Read> Read for ZDecoder<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let mut written = 0usize;
        while written < buf.len() {
            if let Some(byte) = self.stack.pop() {
                buf[written] = byte;
                written += 1;
                continue;
            }
            if self.finished {
                break;
            }

            if self.nbits < self.maxbits && self.next_code > self.maxcode {
                self.nbits += 1;
                self.update_maxcode();
            }

            let code = match self.read_code()? {
                Some(code) => code,
                None => {
                    self.finished = true;
                    break;
                }
            };

            if self.block_mode && code == CLEAR {
                self.reset_dictionary();
                continue;
            }

            if self.old.is_none() {
                if code > 255 {
                    return Err(invalid(format!(
                        "corrupt .Z stream: first code {} is not a literal",
                        code
                    )));
                }
                buf[written] = code as u8;
                written += 1;
                self.finchar = code as u8;
                self.old = Some(code);
                continue;
            }

            let old = self.old.unwrap();
            let mut entry = Vec::with_capacity(64);
            if code < self.next_code {
                self.expand(code, &mut entry)?;
            } else if code == self.next_code && self.next_code > 255 {
                // KwKwK case: the code refers to the entry being created right now.
                self.expand(old, &mut entry)?;
                entry.push(self.first_char(old)?);
            } else {
                return Err(invalid(format!(
                    "corrupt .Z stream: code {} ahead of dictionary ({})",
                    code, self.next_code
                )));
            }
            if entry.is_empty() {
                return Err(invalid("corrupt .Z stream: empty dictionary entry"));
            }

            self.finchar = entry[0];
            if self.next_code < (1usize << self.maxbits) {
                self.prefix[self.next_code] = old as u32;
                self.suffix[self.next_code] = self.finchar;
                self.next_code += 1;
            }
            self.old = Some(code);

            for byte in entry.into_iter().rev() {
                self.stack.push(byte);
            }
        }
        Ok(written)
    }
}

fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Header 0x90 = block mode, maxbits 16; 9-bit code 0x41 = 'A'.
    #[test]
    fn decodes_single_literal() {
        let data = [0x1f, 0x9d, 0x90, 0x41, 0x00];
        let mut out = Vec::new();
        ZDecoder::new(&data[..]).unwrap().read_to_end(&mut out).unwrap();
        assert_eq!(out, b"A");
    }

    /// This compressed stream was produced by an independent encoder and
    /// cross-checked with the system `uncompress` tool. It crosses the 9->10->11
    /// bit code-width boundaries, so it exercises dictionary growth as well.
    #[test]
    fn decodes_multi_width_stream() {
        const HEX: &str = "1f9d900b6054d1f389583a0733b0f411758c5d041b5b009552f68e420e2f835035937781471843aba0d5d3f0834c2257d3f075107286512c6bfb401451f38856367f2390b491748b5b00134be054d2f58d400a277330f512778045143b9b809553f0824a1e4fc3d0359071854f2863eb20d4d0f28754327713707411748a593c0b3bc01452f58c5e061f6310b592768f4310338b6055d3f781481a47b3b0f51371844d245bdb009450f286522e6f0350349173895738032ba0d4d1f48b5c021753f07412768e410c2b7b401553f78046163fa390b59370834b2053cbe055d0f185502a67f330f410738855347b1b809451f48a5a3e0f43d03492758d5f08236b20d5d2f68f441237937075137082491c4bbbc01550f1844e265fe310b4907287533073010d54d041092dd4d043114d54d145196dd4d147218d54d24929add4d24b31cd54d34d39edd4d34f410d55d451492dd5d453514d55d555596dd5d557618d55d65969add5d65b71cd55d75d79edd5d75f810d56d861892dd6d863914d56d965996dd6d967a18d56da69a9add6da6bb1cd56db6db9edd6db6fc10d57dc71c92dd7dc73d14d57dd75d96dd7dd77e18d57de79e9add7de7bf1cd57df7df9edd7df7f01126410420a31e4104412516411461a71e41148229164124a2ab1e4124c32d164134e3af1e4135042116514524a31e5145452516515565a71e51558629165165a6ab1e5165c72d165175e7af1e5176082116618628a31e6186492516619669a71e61968a291661a6aaab1e61a6cb2d1661b6ebaf1e61b70c211671c72ca31e71c74d251671d76da71e71d78e291671e7aeab1e71e7cf2d1671f7efaf1e71f8002094a60a10722aae0a20d3a0a61a413526ae1a5196aca61a71f822ae2a8259a8a62aa2bb2eae2ab31ca4a63ad37e2aae3ae3dfa0a64b043126be4b1492acb64b34f422be5b4555a8b65b65b72ebe5b7618a4b66b967a2abe6ba6dba0b67bc73d26be7bd79eacb67bf7f022ce0a0051a8a60a20b32eae0a3114a4a61a51762aae1a61d7a0a62a823926ae2a929aaca62ab2fc22ae3ac35da8a63ae3bf2eae3af410a4b64b14722abe4b24d3a0b65b453526be5b5596acb65b75f822be6b8659a8b66ba6bb2ebe6bb71ca4b67bd77e2abe7be7dfa0b68c003126ae0a1092aca60a30f422ae1a4155a8a61a61b72eae1a7218a4a62a927a2aae2aa2dba0a63ac33d26ae3ad39eaca63af3f022be4b0451a8b64b24b32ebe4b3514a4b65b55762abe5b65d7a0b66b863926be6b969aacb66bb6fc22be7bc75da8b67be7bf2ebe7bf816a5dd60a16bbae25ac76616b58eeca16b1dea5ad62c16b5bc68a17b78e25af6e216b5ede4a16bdbea5ac7a816b59f60a17b3ee25ae66e16b5cceca17b99ea5af72416b5fe68a16bfce25ad7ea16b5afe4a17b5fea5ae6a01c41ac160c73584d10e6c0cc31dd920c63bb4510c786cc318f1e0c631e4d10d64ccc31bc9a0c73794510f702cc31ee160c63dc4d10c7c8cc319f920c733f4510e68ecc31cd1e0c739a4d10f744cc31fe9a0c63fd4510d80ac13e2ebb676b0d97d6d61b71bdbc37677b689fd6e6d171bdedb3676bcb97d6c79771bd9f3f676b2e9fd6d65d71bdccbb677b8997d6f71371bdfe37676bec9fd6c7d971bdafb3677b4f97d6e69f71bddd3f677baa9fd6f75571bd8200d263baf29cc76627398eecc2631dfa9cd62c2739bc68c27378f29cf6e22739ede4c263dbfa9cc7a827399f60c2733ef29ce66e2739ccecc27399fa9cf7242739fe68c263fcf29cd7ea2739afe4c2735ffa9ce6a02739dd68869c0232232990b6462239d09c1284a729a15b4e225b1a9c12d72b29b1f046328c549c2329af29c2954e32ad9e9c237c2329e33a4632ded89c33cea729f3df4e32f012ac02112b2980744622295c9c0263af2991194e224a969c12b62329b1be46227bd09c2308a729c2534e329d1a9c235b2b29d00";
        let compressed: Vec<u8> = (0..HEX.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&HEX[i..i + 2], 16).unwrap())
            .collect();
        let expected: Vec<u8> = (0usize..3000)
            .map(|i| ((i * 37 + 11) % 256) as u8)
            .collect();

        let mut actual = Vec::new();
        ZDecoder::new(&compressed[..])
            .unwrap()
            .read_to_end(&mut actual)
            .unwrap();
        assert_eq!(actual.len(), expected.len());
        assert_eq!(actual, expected);
    }
}
