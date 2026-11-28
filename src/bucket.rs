//
// bucket.rs -- GDBM bucket routines
//
// Copyright (c) 2019-2024 Jeff Garzik
//
// This file is part of the gdbm-native software project covered under
// the MIT License.  For the full license text, please see the LICENSE
// file in the root directory of this project.
// SPDX-License-Identifier: MIT

use std::collections::{HashMap, HashSet};
use std::io::{self, Read, Write};

use crate::avail::{self, AvailElem};
use crate::hashutil::PartialKey;
use crate::ser::{Alignment, Format, Offset, read32, read64, write32, write64};

#[derive(Debug, Copy, Clone)]
pub struct BucketElement {
    pub hash: u32,
    pub key_start: PartialKey,
    pub data_ofs: u64,
    pub key_size: u32,
    pub data_size: u32,
}

impl Default for BucketElement {
    fn default() -> Self {
        Self {
            hash: 0xffff_ffff,
            key_start: PartialKey::default(),
            data_ofs: 0,
            key_size: 0,
            data_size: 0,
        }
    }
}

impl BucketElement {
    pub fn sizeof(layout: Format) -> u32 {
        match layout.offset {
            Offset::Small => 20,
            Offset::Lfs => 24,
        }
    }

    pub fn new(hash: u32, key: &[u8], data: &[u8], offset: u64) -> Self {
        Self {
            hash,
            key_start: PartialKey::new(key),
            data_ofs: offset,
            key_size: key.len() as u32,
            data_size: data.len() as u32,
        }
    }

    pub fn from_reader(layout: Format, reader: &mut impl Read) -> io::Result<Self> {
        let hash = read32(layout.endian, reader)?;

        let key_start = PartialKey::from_reader(reader)?;

        let data_ofs = match layout.offset {
            Offset::Small => u64::from(read32(layout.endian, reader)?),
            Offset::Lfs => read64(layout.endian, reader)?,
        };

        let key_size = read32(layout.endian, reader)?;
        let data_size = read32(layout.endian, reader)?;

        Ok(BucketElement {
            hash,
            key_start,
            data_ofs,
            key_size,
            data_size,
        })
    }

    pub fn serialize(&self, layout: Format, writer: &mut impl Write) -> io::Result<()> {
        write32(layout.endian, writer, self.hash)?;

        self.key_start.serialize(writer)?;

        match layout.offset {
            Offset::Small => write32(layout.endian, writer, self.data_ofs as u32)?,
            Offset::Lfs => write64(layout.endian, writer, self.data_ofs)?,
        }

        write32(layout.endian, writer, self.key_size)?;
        write32(layout.endian, writer, self.data_size)?;

        Ok(())
    }

    pub fn is_occupied(&self) -> bool {
        self.hash != 0xffff_ffff
    }

    // Whether the record has a size C GDBM can hold and lies within allocated file space. Like C
    // GDBM's gdbm_bucket_element_valid_p(), check before trusting an element read from disk.
    // C's sizes are ints, so negative (above i32::MAX here) sizes are invalid, and it reads
    // key and data into one buffer whose int size must not overflow.
    pub fn is_valid(&self, next_block: u64) -> bool {
        let size = u64::from(self.key_size) + u64::from(self.data_size);
        size <= i32::MAX as u64
            && self
                .data_ofs
                .checked_add(size)
                .is_some_and(|end| end <= next_block)
    }
}

#[derive(Debug)]
pub struct Bucket {
    dirty: bool,
    // on-disk gdbm database hash bucket
    pub avail: Vec<AvailElem>,
    pub bits: u32,
    pub count: u32,
    pub tab: Vec<BucketElement>,
}

impl Bucket {
    pub const AVAIL: u32 = 6;

    // An empty bucket with len slots.
    pub fn new(bits: u32, len: usize, avail: Vec<AvailElem>) -> Self {
        Self {
            dirty: true,
            avail,
            bits,
            count: 0,
            tab: vec![BucketElement::default(); len],
        }
    }

    pub fn from_reader(elems: u32, layout: Format, reader: &mut impl Read) -> io::Result<Self> {
        // read avail section
        let av_count = read32(layout.endian, reader)?;

        // paddding
        if layout.alignment.is64() {
            read32(layout.endian, reader)?;
        }

        if av_count > Self::AVAIL {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("bucket avail count {av_count} exceeds {}", Self::AVAIL),
            ));
        }

        // read av_count entries from bucket_avail[]
        let mut avail = (0..av_count)
            .map(|_| AvailElem::from_reader(layout, reader))
            .collect::<io::Result<Vec<_>>>()?;

        // read remaining to-be-ignored entries from bucket_avail[]
        (av_count..Self::AVAIL)
            .try_for_each(|_| AvailElem::from_reader(layout, reader).map(|_| ()))?;

        // maintain intrinsic: avail is always sorted by size
        avail.sort();

        // read misc. section
        let bits = read32(layout.endian, reader)?;
        let count = read32(layout.endian, reader)?;

        // read bucket elements section
        let tab = (0..elems)
            .map(|_| BucketElement::from_reader(layout, reader))
            .collect::<io::Result<Vec<_>>>()?;

        Ok(Bucket {
            dirty: false,
            avail,
            bits,
            count,
            tab,
        })
    }

    pub fn serialize(&self, layout: Format, writer: &mut impl Write) -> io::Result<()> {
        assert!(self.avail.len() as u32 <= Self::AVAIL);

        //
        // avail section
        //

        write32(layout.endian, writer, self.avail.len() as u32)?;

        // padding
        if layout.alignment.is64() {
            write32(layout.endian, writer, 0)?;
        }

        // valid avail elements
        self.avail
            .iter()
            .try_for_each(|elem| elem.serialize(layout, writer))?;

        // dummy avail elements
        (self.avail.len() as u32..Self::AVAIL)
            .try_for_each(|_| AvailElem::default().serialize(layout, writer))?;

        //
        // misc section
        //
        write32(layout.endian, writer, self.bits)?;
        write32(layout.endian, writer, self.count)?;

        //
        // bucket elements section
        //
        self.tab
            .iter()
            .try_for_each(|elem| elem.serialize(layout, writer))?;

        Ok(())
    }

    pub fn sizeof(layout: Format) -> u32 {
        // 4 bytes each for bits, count and av_count + padding
        Self::AVAIL * AvailElem::sizeof(layout)
            + match layout.alignment {
                Alignment::Align32 => 12,
                Alignment::Align64 => 16,
            }
    }

    // Number of occupied slots. For a sound bucket this equals count.
    pub fn occupied(&self) -> u32 {
        self.tab.iter().filter(|elem| elem.is_occupied()).count() as u32
    }

    // Insert an element at the first free slot from its home slot and return that slot, or None
    // if every slot is occupied (only possible in a corrupt bucket, as callers split full ones).
    #[must_use]
    pub fn insert(&mut self, element: BucketElement) -> Option<usize> {
        let len = self.tab.len();
        let index = (0..len)
            .map(|index| (index + element.hash as usize) % len)
            .find(|&index| !self.tab[index].is_occupied())?;

        self.tab[index] = element;
        self.count += 1;
        self.dirty = true;

        Some(index)
    }

    // remove an element - we assume there's an element
    pub fn remove(&mut self, offset: usize) -> BucketElement {
        let elem = self.tab[offset];
        let len = self.tab.len();

        // remove element from table
        self.tab[offset] = BucketElement::default();
        self.count = self.count.saturating_sub(1);

        let mut last_ofs = offset;
        let mut elem_ofs = (offset + 1) % len;
        while elem_ofs != last_ofs && self.tab[elem_ofs].is_occupied() {
            let home = (self.tab[elem_ofs].hash as usize) % len;
            if (last_ofs < elem_ofs && (home <= last_ofs || home > elem_ofs))
                || (last_ofs > elem_ofs && home <= last_ofs && home > elem_ofs)
            {
                self.tab[last_ofs] = self.tab[elem_ofs];
                self.tab[elem_ofs] = BucketElement::default();
                last_ofs = elem_ofs;
            }

            elem_ofs = (elem_ofs + 1) % len;
        }

        self.dirty = true;

        elem
    }

    // Split into two buckets by the next hash bit. None only if an element does not fit, which
    // cannot happen: each new bucket has as many slots as this one.
    pub fn split(&self) -> Option<(Bucket, Bucket)> {
        let mask = 0x80_00_00_00_u32.checked_shr(self.bits.checked_add(1)?)?;
        let (avail0, avail1) = avail::partition_elems(&self.avail);
        let mut bucket0 = Bucket::new(self.bits + 1, self.tab.len(), avail0);
        let mut bucket1 = Bucket::new(self.bits + 1, self.tab.len(), avail1);

        self.tab
            .iter()
            .filter(|elem| elem.is_occupied())
            .try_for_each(|&elem| {
                if elem.hash & mask == 0 {
                    bucket0.insert(elem)
                } else {
                    bucket1.insert(elem)
                }
                .map(|_| ())
            })?;

        Some((bucket0, bucket1))
    }

    pub fn allocate(&mut self, size: u32) -> Option<(u64, u32)> {
        avail::remove_elem(&mut self.avail, size).inspect(|_| self.dirty = true)
    }

    pub fn free(&mut self, offset: u64, length: u32) {
        avail::insert_elem(&mut self.avail, offset, length);
        self.dirty = true;
    }
}

#[derive(Debug)]
pub struct BucketCache {
    pub cachesize: usize,
    buckets: HashMap<u64, Bucket>,
    // 1st element is MRU
    queue: Vec<u64>,
    // Offsets of the cached buckets that may be dirty: those inserted dirty or handed out for
    // modification since clear_dirty(). Lets dirty_list() avoid scanning the whole cache.
    maybe_dirty: HashSet<u64>,
}

impl BucketCache {
    pub fn new(cachesize: usize, bucket: Option<(u64, Bucket)>) -> BucketCache {
        let buckets = bucket.into_iter().collect::<HashMap<_, _>>();
        let queue = buckets.keys().copied().collect();
        let maybe_dirty = buckets
            .iter()
            .filter_map(|(offset, bucket)| bucket.dirty.then_some(*offset))
            .collect();

        BucketCache {
            cachesize,
            buckets,
            queue,
            maybe_dirty,
        }
    }

    // The dirty buckets, in file order.
    pub fn dirty_list(&self) -> Vec<(u64, &Bucket)> {
        let mut dl = self
            .maybe_dirty
            .iter()
            .filter_map(|offset| {
                self.buckets
                    .get(offset)
                    .filter(|bucket| bucket.dirty)
                    .map(|bucket| (*offset, bucket))
            })
            .collect::<Vec<_>>();
        dl.sort_unstable_by_key(|(offset, _)| *offset);
        dl
    }

    pub fn clear_dirty(&mut self) {
        for offset in self.maybe_dirty.drain() {
            if let Some(bucket) = self.buckets.get_mut(&offset) {
                bucket.dirty = false;
            }
        }
    }

    pub fn contains(&self, bucket_ofs: u64) -> bool {
        self.buckets.contains_key(&bucket_ofs)
    }

    /// `set_current` moves `bucket_offset` to the front of the MRU queue.
    pub fn set_current(&mut self, bucket_offset: u64) {
        self.queue
            .iter()
            .position(|&o| o == bucket_offset)
            .inspect(|pos| {
                self.queue.copy_within(0..*pos, 1);
                self.queue[0] = bucket_offset;
            });
    }

    #[must_use]
    /// `insert` inserts the [`Bucket`] into the cache and returns the evicted [`Bucket`] if any, and
    /// if it is dirty (needs writing).
    pub fn insert(&mut self, bucket_offset: u64, bucket: Bucket) -> Option<(u64, Bucket)> {
        if bucket.dirty {
            self.maybe_dirty.insert(bucket_offset);
        }
        if self.buckets.insert(bucket_offset, bucket).is_some() {
            None // bucket already in queue, nothing to evict
        } else {
            let evicted = (self.queue.len() >= self.cachesize)
                .then_some(())
                .and_then(|()| self.queue.pop())
                .and_then(|offset| {
                    // no longer cached, so no longer this cache's to write
                    self.maybe_dirty.remove(&offset);
                    self.buckets
                        .remove(&offset)
                        .filter(|bucket| bucket.dirty)
                        .map(|bucket| (offset, bucket))
                });
            self.queue.push(bucket_offset);

            evicted
        }
    }

    pub fn current_bucket(&self) -> Option<&Bucket> {
        self.queue
            .first()
            .map(|offset| self.buckets.get(offset).unwrap())
    }

    pub fn current_bucket_offset(&self) -> Option<u64> {
        self.queue.iter().copied().next()
    }

    // The current bucket, for modification: it is assumed to become dirty.
    pub fn current_bucket_mut(&mut self) -> Option<&mut Bucket> {
        let offset = *self.queue.first()?;
        self.maybe_dirty.insert(offset);
        self.buckets.get_mut(&offset)
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn bucket_remove() {
        struct Test<'a> {
            name: &'a str,
            hashes: [u32; 4],
            offset: usize,
            expected: [u32; 4],
        }

        [
            Test {
                name: "first and only",
                hashes: [0, 0xffff_ffff, 0xffff_ffff, 0xffff_ffff],
                offset: 0,
                expected: [0xffff_ffff, 0xffff_ffff, 0xffff_ffff, 0xffff_ffff],
            },
            Test {
                name: "last and only",
                hashes: [0xffff_ffff, 0xffff_ffff, 0xffff_ffff, 1],
                offset: 3,
                expected: [0xffff_ffff, 0xffff_ffff, 0xffff_ffff, 0xffff_ffff],
            },
            Test {
                name: "dup hash",
                hashes: [0, 0, 0xffff_ffff, 0xffff_ffff],
                offset: 0,
                expected: [0, 0xffff_ffff, 0xffff_ffff, 0xffff_ffff],
            },
            Test {
                name: "dup hash, non-sequential",
                hashes: [0, 1, 0, 0xffff_ffff],
                offset: 0,
                expected: [0, 1, 0xffff_ffff, 0xffff_ffff],
            },
            Test {
                name: "dup hash, wrapped",
                hashes: [3, 1, 2, 3],
                offset: 3,
                expected: [0xffff_ffff, 1, 2, 3],
            },
            Test {
                name: "dup hash, wrapped, non-sequential",
                hashes: [2, 2, 2, 3],
                offset: 2,
                expected: [2, 0xffff_ffff, 2, 3],
            },
        ]
        .into_iter()
        .try_for_each(
            |Test {
                 name,
                 hashes,
                 offset,
                 expected,
             }| {
                let tab = hashes
                    .iter()
                    .map(|&hash| match hash {
                        0xffff_ffff => BucketElement::default(),
                        hash => BucketElement {
                            hash,
                            ..Default::default()
                        },
                    })
                    .collect::<Vec<_>>();

                let mut bucket = Bucket {
                    dirty: true,
                    avail: vec![],
                    bits: 0, /* unused */
                    count: tab.iter().filter(|elem| elem.is_occupied()).count() as u32,
                    tab,
                };

                bucket.remove(offset);

                let got = bucket.tab.iter().map(|elem| elem.hash).collect::<Vec<_>>();
                (got == expected).then_some(()).ok_or_else(|| {
                    format!("  failed: {name}\nexpected: {expected:?}\n     got: {got:?}")
                })
            },
        )
        .map_err(|e| println!("{e}"))
        .unwrap();
    }

    #[test]
    fn insert() {
        // Ensure cache eviction mechanism works.
        struct Test {
            name: &'static str,
            bucket: Option<bool>,
            expected: bool,
        }

        [
            Test {
                name: "cache empty",
                bucket: None,
                expected: false,
            },
            Test {
                name: "cache clean add",
                bucket: Some(false),
                expected: false,
            },
            Test {
                name: "cache dirty add",
                bucket: Some(true),
                expected: true,
            },
        ]
        .into_iter()
        .try_for_each(|test| {
            let mut cache = BucketCache::new(
                1,
                test.bucket.map(|dirty| {
                    let mut bucket = Bucket::new(0, 0, vec![]);
                    bucket.dirty = dirty;

                    (100, bucket)
                }),
            );

            println!("{cache:?}");
            let evicted = cache.insert(200, Bucket::new(0, 0, vec![]));

            (evicted.is_some() == test.expected)
                .then_some(())
                .ok_or_else(|| format!("{}: expected {}", test.name, test.expected))
        })
        .unwrap();
    }

    // dirty_list() finds dirty buckets however they became dirty, in file order, and
    // clear_dirty() resets them.
    #[test]
    fn cache_dirty_list() {
        let clean = |offset| {
            let mut bucket = Bucket::new(0, 4, vec![]);
            bucket.dirty = false;
            (offset, bucket)
        };
        let offsets = |cache: &BucketCache| {
            cache
                .dirty_list()
                .iter()
                .map(|(offset, _)| *offset)
                .collect::<Vec<_>>()
        };

        // created with a dirty bucket
        let mut cache = BucketCache::new(8, Some((300, Bucket::new(0, 4, vec![]))));
        assert_eq!(offsets(&cache), [300]);

        // inserted clean and dirty
        let (offset, bucket) = clean(200);
        assert!(cache.insert(offset, bucket).is_none());
        assert!(cache.insert(100, Bucket::new(0, 4, vec![])).is_none());
        assert_eq!(offsets(&cache), [100, 300]);

        cache.clear_dirty();
        assert_eq!(offsets(&cache), Vec::<u64>::new());

        // modified through the current bucket
        cache.set_current(200);
        cache.current_bucket_mut().unwrap().free(4096, 100);
        assert_eq!(offsets(&cache), [200]);

        // handed out for modification but left unchanged
        cache.clear_dirty();
        cache.set_current(300);
        assert!(cache.current_bucket_mut().unwrap().allocate(100).is_none());
        assert_eq!(offsets(&cache), Vec::<u64>::new());

        // evicted while dirty: returned to the caller, no longer listed
        let mut cache = BucketCache::new(1, Some((300, Bucket::new(0, 4, vec![]))));
        assert!(cache.insert(100, clean(100).1).is_some());
        assert_eq!(offsets(&cache), Vec::<u64>::new());
    }

    // Evicted buckets are forgotten: the set of possibly dirty offsets cannot outgrow the cache,
    // however many dirty buckets pass through it between clear_dirty() calls (compact() and
    // recover() fill a database without clearing).
    #[test]
    fn cache_dirty_tracking_is_bounded() {
        let mut cache = BucketCache::new(4, None);
        for offset in (1..=1000).map(|n| n * 512) {
            let _ = cache.insert(offset, Bucket::new(0, 4, vec![]));
            assert!(cache.maybe_dirty.len() <= 4, "{}", cache.maybe_dirty.len());
        }
        assert_eq!(cache.dirty_list().len(), 4);

        // a bucket that is evicted, then cached again clean, is not listed
        let mut clean = Bucket::new(0, 4, vec![]);
        clean.dirty = false;
        let _ = cache.insert(512, clean);
        assert_eq!(cache.dirty_list().len(), 3);
        assert!(cache.dirty_list().iter().all(|(offset, _)| *offset != 512));
    }
}
