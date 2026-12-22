use half::bf16;
use serde::{Deserialize, Serialize};

use crate::error::HnswError;

/// Distance metric used for similarity computation.
///
/// All variants return **smaller values for more similar vectors**, which keeps
/// the downstream nearest-neighbor logic uniform. In particular
/// [`DistanceMetric::InnerProduct`] returns `−dot(a, b)` so that "higher inner
/// product" maps to "smaller distance".
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum DistanceMetric {
    /// Euclidean distance — √Σ (aᵢ − bᵢ)².
    Euclidean,
    /// Cosine distance — 1 − cos(θ). Returns `1.0` when either vector is (near-)zero.
    Cosine,
    /// Negative inner product — −Σ aᵢ bᵢ.
    InnerProduct,
    /// Manhattan distance — Σ |aᵢ − bᵢ|.
    Manhattan,
}

/// Largest accepted squared norm. Two vectors within it have finite distances
/// under every metric: none can exceed `(|a| + |b|)²`, which is `f32::MAX`.
const MAX_SQUARED_NORM: f32 = f32::MAX / 4.0;

impl DistanceMetric {
    /// Computes the distance between two `bf16` vectors.
    ///
    /// # Errors
    /// See [`DistanceMetric::compute_f32`].
    pub fn compute(self, a: &[bf16], b: &[bf16]) -> Result<f32, HnswError> {
        self.checked(a, b)
    }

    /// Computes the distance between two `f32` vectors.
    ///
    /// # Errors
    /// Returns [`HnswError::DimensionMismatch`] for different lengths, or
    /// [`HnswError::Generic`] if a vector is not finite or its norm exceeds
    /// about 9.2e18.
    pub fn compute_f32(self, a: &[f32], b: &[f32]) -> Result<f32, HnswError> {
        self.checked(a, b)
    }

    /// Computes the distance between an `f32` query and a stored `bf16`
    /// vector, the way a search does: only the stored vector is quantized.
    ///
    /// # Errors
    /// See [`DistanceMetric::compute_f32`].
    pub fn compute_mixed(self, a: &[f32], b: &[bf16]) -> Result<f32, HnswError> {
        self.checked(a, b)
    }

    fn checked<A: Element, B: Element>(self, a: &[A], b: &[B]) -> Result<f32, HnswError> {
        if a.len() != b.len() {
            return Err(HnswError::DimensionMismatch {
                name: "distance".to_string(),
                expected: a.len(),
                got: b.len(),
            });
        }
        let scale_a = self.scale(a, "distance")?;
        let scale_b = self.scale(b, "distance")?;
        Ok(self.finish(self.rank(a, scale_a, b, scale_b)))
    }

    /// Validates a vector and returns the factor its products are scaled by:
    /// the reciprocal norm for [`DistanceMetric::Cosine`], or `0` for a
    /// (near-)zero vector, whose distance to everything is then `1`.
    pub(crate) fn scale<A: Element>(self, vector: &[A], name: &str) -> Result<f32, HnswError> {
        let squared_norm = dot(vector, vector);
        // NaN and infinity in the vector lead to the same in the norm.
        if squared_norm.is_nan() || squared_norm > MAX_SQUARED_NORM {
            return Err(HnswError::Generic {
                name: name.to_string(),
                source: "vectors must be finite, with a norm below 9.2e18".into(),
            });
        }
        let norm = squared_norm.sqrt();
        Ok(match self {
            Self::Cosine if norm >= f32::EPSILON => 1.0 / norm,
            Self::Cosine => 0.0,
            _ => 1.0,
        })
    }

    /// A value that orders pairs of vectors like their distance does, and
    /// takes less work. [`DistanceMetric::finish`] turns it into the distance.
    #[inline]
    pub(crate) fn rank<A: Element, B: Element>(
        self,
        a: &[A],
        scale_a: f32,
        b: &[B],
        scale_b: f32,
    ) -> f32 {
        match self {
            Self::Euclidean => fold::<SquaredDifference, A, B>(a, b),
            Self::Cosine => (1.0 - dot(a, b) * scale_a * scale_b).clamp(0.0, 2.0),
            Self::InnerProduct => -dot(a, b),
            Self::Manhattan => fold::<AbsoluteDifference, A, B>(a, b),
        }
    }

    #[inline]
    pub(crate) fn finish(self, rank: f32) -> f32 {
        match self {
            Self::Euclidean => rank.sqrt(),
            _ => rank,
        }
    }
}

fn dot<A: Element, B: Element>(a: &[A], b: &[B]) -> f32 {
    fold::<Product, A, B>(a, b)
}

/// A vector component that widens to `f32` without loss.
pub(crate) trait Element: Copy {
    fn widen(self) -> f32;
    /// # Safety
    /// `at` must be valid for reading [`Register::LANES`] elements, and the
    /// CPU must support the instructions of `R`.
    unsafe fn load<R: Register>(at: *const Self) -> R;
}

impl Element for f32 {
    #[inline(always)]
    fn widen(self) -> f32 {
        self
    }

    #[inline(always)]
    unsafe fn load<R: Register>(at: *const Self) -> R {
        unsafe { R::load_f32(at) }
    }
}

impl Element for bf16 {
    #[inline(always)]
    fn widen(self) -> f32 {
        // `bf16::to_f32` also quiets NaN, a branch in the middle of the loop.
        f32::from_bits((self.to_bits() as u32) << 16)
    }

    #[inline(always)]
    unsafe fn load<R: Register>(at: *const Self) -> R {
        unsafe { R::load_bf16(at) }
    }
}

/// What [`fold`] adds up for every pair of components.
trait Term {
    /// # Safety
    /// The CPU must support the instructions of `R`.
    unsafe fn add<R: Register>(sum: R, a: R, b: R) -> R;
    fn of(a: f32, b: f32) -> f32;
}

struct Product;
struct SquaredDifference;
struct AbsoluteDifference;

impl Term for Product {
    #[inline(always)]
    unsafe fn add<R: Register>(sum: R, a: R, b: R) -> R {
        unsafe { R::mul_add(a, b, sum) }
    }

    #[inline(always)]
    fn of(a: f32, b: f32) -> f32 {
        a * b
    }
}

impl Term for SquaredDifference {
    #[inline(always)]
    unsafe fn add<R: Register>(sum: R, a: R, b: R) -> R {
        unsafe {
            let difference = R::sub(a, b);
            R::mul_add(difference, difference, sum)
        }
    }

    #[inline(always)]
    fn of(a: f32, b: f32) -> f32 {
        (a - b) * (a - b)
    }
}

impl Term for AbsoluteDifference {
    #[inline(always)]
    unsafe fn add<R: Register>(sum: R, a: R, b: R) -> R {
        unsafe { R::sum(sum, R::abs(R::sub(a, b))) }
    }

    #[inline(always)]
    fn of(a: f32, b: f32) -> f32 {
        (a - b).abs()
    }
}

/// The operations of one SIMD register of `f32` lanes.
///
/// The loop is written out for SIMD instead of being left to the optimizer,
/// because a size-optimized build does not vectorize loops.
///
/// # Safety
/// The methods may only run on a CPU that supports the instructions of the
/// implementing type; the loads read `LANES` elements from `at`.
#[allow(clippy::missing_safety_doc)]
pub(crate) trait Register: Copy {
    const LANES: usize;
    unsafe fn zero() -> Self;
    unsafe fn load_f32(at: *const f32) -> Self;
    unsafe fn load_bf16(at: *const bf16) -> Self;
    unsafe fn sum(self, other: Self) -> Self;
    unsafe fn sub(self, other: Self) -> Self;
    unsafe fn abs(self) -> Self;
    /// `self * factor + addend`
    unsafe fn mul_add(self, factor: Self, addend: Self) -> Self;
    unsafe fn total(self) -> f32;
}

/// Sums a [`Term`] over two vectors; the longer one is cut to the shorter.
#[inline]
fn fold<T: Term, A: Element, B: Element>(a: &[A], b: &[B]) -> f32 {
    #[cfg(target_arch = "aarch64")]
    // SAFETY: NEON is part of the baseline of every aarch64 target.
    return unsafe { fold_with::<std::arch::aarch64::float32x4_t, T, A, B>(a, b) };

    #[cfg(target_arch = "x86_64")]
    {
        #[target_feature(enable = "avx2,fma")]
        unsafe fn avx2<T: Term, A: Element, B: Element>(a: &[A], b: &[B]) -> f32 {
            unsafe { fold_with::<std::arch::x86_64::__m256, T, A, B>(a, b) }
        }
        if is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma") {
            // SAFETY: both features were just detected.
            return unsafe { avx2::<T, A, B>(a, b) };
        }
    }

    #[cfg(not(target_arch = "aarch64"))]
    // SAFETY: plain arrays need no CPU support.
    unsafe {
        fold_with::<[f32; 4], T, A, B>(a, b)
    }
}

/// # Safety
/// The CPU must support the instructions of `R`.
#[inline(always)]
unsafe fn fold_with<R: Register, T: Term, A: Element, B: Element>(a: &[A], b: &[B]) -> f32 {
    let length = a.len().min(b.len());
    let (a, b) = (&a[..length], &b[..length]);
    let mut at = 0;
    // SAFETY: every load starts at `at` or a whole number of registers later,
    // and the loop conditions keep its last element below `length`.
    let mut total = unsafe {
        let next = |sum: R, at: usize| {
            T::add(
                sum,
                A::load(a.as_ptr().add(at)),
                B::load(b.as_ptr().add(at)),
            )
        };
        let zero = R::zero();
        let (mut s0, mut s1, mut s2, mut s3) = (zero, zero, zero, zero);
        while at + 4 * R::LANES <= length {
            s0 = next(s0, at);
            s1 = next(s1, at + R::LANES);
            s2 = next(s2, at + 2 * R::LANES);
            s3 = next(s3, at + 3 * R::LANES);
            at += 4 * R::LANES;
        }
        while at + R::LANES <= length {
            s0 = next(s0, at);
            at += R::LANES;
        }
        s0.sum(s1).sum(s2.sum(s3)).total()
    };
    for (a, b) in a[at..].iter().zip(&b[at..]) {
        total += T::of(a.widen(), b.widen());
    }
    total
}

#[cfg(target_arch = "aarch64")]
mod neon {
    use super::{Register, bf16};
    use std::arch::aarch64::*;

    impl Register for float32x4_t {
        const LANES: usize = 4;

        #[inline(always)]
        unsafe fn zero() -> Self {
            unsafe { vdupq_n_f32(0.0) }
        }
        #[inline(always)]
        unsafe fn load_f32(at: *const f32) -> Self {
            unsafe { vld1q_f32(at) }
        }
        #[inline(always)]
        unsafe fn load_bf16(at: *const bf16) -> Self {
            unsafe { vreinterpretq_f32_u32(vshll_n_u16::<16>(vld1_u16(at.cast()))) }
        }
        #[inline(always)]
        unsafe fn sum(self, other: Self) -> Self {
            unsafe { vaddq_f32(self, other) }
        }
        #[inline(always)]
        unsafe fn sub(self, other: Self) -> Self {
            unsafe { vsubq_f32(self, other) }
        }
        #[inline(always)]
        unsafe fn abs(self) -> Self {
            unsafe { vabsq_f32(self) }
        }
        #[inline(always)]
        unsafe fn mul_add(self, factor: Self, addend: Self) -> Self {
            unsafe { vfmaq_f32(addend, self, factor) }
        }
        #[inline(always)]
        unsafe fn total(self) -> f32 {
            unsafe { vaddvq_f32(self) }
        }
    }
}

#[cfg(target_arch = "x86_64")]
mod avx2 {
    use super::{Register, bf16};
    use std::arch::x86_64::*;

    impl Register for __m256 {
        const LANES: usize = 8;

        #[inline(always)]
        unsafe fn zero() -> Self {
            unsafe { _mm256_setzero_ps() }
        }
        #[inline(always)]
        unsafe fn load_f32(at: *const f32) -> Self {
            unsafe { _mm256_loadu_ps(at) }
        }
        #[inline(always)]
        unsafe fn load_bf16(at: *const bf16) -> Self {
            unsafe {
                let bits = _mm256_cvtepu16_epi32(_mm_loadu_si128(at.cast()));
                _mm256_castsi256_ps(_mm256_slli_epi32::<16>(bits))
            }
        }
        #[inline(always)]
        unsafe fn sum(self, other: Self) -> Self {
            unsafe { _mm256_add_ps(self, other) }
        }
        #[inline(always)]
        unsafe fn sub(self, other: Self) -> Self {
            unsafe { _mm256_sub_ps(self, other) }
        }
        #[inline(always)]
        unsafe fn abs(self) -> Self {
            unsafe { _mm256_andnot_ps(_mm256_set1_ps(-0.0), self) }
        }
        #[inline(always)]
        unsafe fn mul_add(self, factor: Self, addend: Self) -> Self {
            unsafe { _mm256_fmadd_ps(self, factor, addend) }
        }
        #[inline(always)]
        unsafe fn total(self) -> f32 {
            unsafe {
                let mut lanes = [0.0f32; 8];
                _mm256_storeu_ps(lanes.as_mut_ptr(), self);
                lanes.iter().sum()
            }
        }
    }
}

/// The fallback for CPUs without a register type above. On aarch64 only the
/// tests use it, as a reference.
#[cfg(any(test, not(target_arch = "aarch64")))]
impl Register for [f32; 4] {
    const LANES: usize = 4;

    #[inline(always)]
    unsafe fn zero() -> Self {
        [0.0; 4]
    }
    #[inline(always)]
    unsafe fn load_f32(at: *const f32) -> Self {
        unsafe { at.cast::<Self>().read_unaligned() }
    }
    #[inline(always)]
    unsafe fn load_bf16(at: *const bf16) -> Self {
        unsafe { at.cast::<[bf16; 4]>().read_unaligned() }.map(Element::widen)
    }
    #[inline(always)]
    unsafe fn sum(self, other: Self) -> Self {
        std::array::from_fn(|lane| self[lane] + other[lane])
    }
    #[inline(always)]
    unsafe fn sub(self, other: Self) -> Self {
        std::array::from_fn(|lane| self[lane] - other[lane])
    }
    #[inline(always)]
    unsafe fn abs(self) -> Self {
        self.map(f32::abs)
    }
    #[inline(always)]
    unsafe fn mul_add(self, factor: Self, addend: Self) -> Self {
        std::array::from_fn(|lane| self[lane] * factor[lane] + addend[lane])
    }
    #[inline(always)]
    unsafe fn total(self) -> f32 {
        self.iter().sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const METRICS: [DistanceMetric; 4] = [
        DistanceMetric::Euclidean,
        DistanceMetric::Cosine,
        DistanceMetric::InnerProduct,
        DistanceMetric::Manhattan,
    ];

    /// Exact components for both types, with a different sign pattern per seed.
    fn vector(dimension: usize, seed: usize) -> Vec<f32> {
        (0..dimension)
            .map(|i| ((i * 7 + seed * 13) % 31) as f32 / 8.0 - 1.75)
            .collect()
    }

    fn reference(metric: DistanceMetric, a: &[f32], b: &[f32]) -> f64 {
        let pairs = || a.iter().zip(b).map(|(a, b)| (*a as f64, *b as f64));
        let dot: f64 = pairs().map(|(a, b)| a * b).sum();
        match metric {
            DistanceMetric::Euclidean => pairs().map(|(a, b)| (a - b).powi(2)).sum::<f64>().sqrt(),
            DistanceMetric::Manhattan => pairs().map(|(a, b)| (a - b).abs()).sum(),
            DistanceMetric::InnerProduct => -dot,
            DistanceMetric::Cosine => {
                let norm = |v: &[f32]| v.iter().map(|x| (*x as f64).powi(2)).sum::<f64>().sqrt();
                1.0 - dot / (norm(a) * norm(b))
            }
        }
    }

    /// Dimensions around every loop boundary, for each combination of types.
    #[test]
    fn distances_match_a_plain_loop() {
        for dimension in (1..=70).chain([128, 384, 1536]) {
            let (a, b) = (vector(dimension, 1), vector(dimension, 2));
            let quantize = |v: &[f32]| v.iter().copied().map(bf16::from_f32).collect::<Vec<_>>();
            let (qa, qb) = (quantize(&a), quantize(&b));
            for metric in METRICS {
                let expected = reference(metric, &a, &b);
                for got in [
                    metric.compute_f32(&a, &b).unwrap(),
                    metric.compute_mixed(&a, &qb).unwrap(),
                    metric.compute(&qa, &qb).unwrap(),
                ] {
                    assert!(
                        (got as f64 - expected).abs() <= expected.abs() * 1e-5 + 1e-5,
                        "{metric:?}, {dimension} dimensions: {got} instead of {expected}"
                    );
                }
            }
            // SAFETY: plain arrays need no CPU support.
            let fallback = unsafe { fold_with::<[f32; 4], AbsoluteDifference, _, _>(&a, &qb) };
            let expected = reference(DistanceMetric::Manhattan, &a, &b);
            assert!((fallback as f64 - expected).abs() <= expected * 1e-5 + 1e-5);
        }
    }

    #[test]
    fn zero_vectors_and_invalid_input() {
        let (zero, one) = ([0.0, 0.0], [1.0, 0.0]);
        let cosine = DistanceMetric::Cosine;
        assert_eq!(cosine.compute_f32(&zero, &one).unwrap(), 1.0);
        assert_eq!(cosine.compute_f32(&one, &one).unwrap(), 0.0);
        assert_eq!(cosine.compute_f32(&one, &[-3.0, 0.0]).unwrap(), 2.0);
        for metric in METRICS {
            assert!(matches!(
                metric.compute_f32(&one, &[1.0]),
                Err(HnswError::DimensionMismatch {
                    expected: 2,
                    got: 1,
                    ..
                })
            ));
            for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY, 1e19] {
                assert!(metric.compute_f32(&one, &[bad, 0.0]).is_err(), "{bad}");
                assert!(metric.compute_f32(&[bad, bad], &one).is_err(), "{bad}");
            }
            let largest = [9.2e18, 0.0];
            let distance = metric.compute_f32(&largest, &[-9.2e18, 0.0]).unwrap();
            assert!(distance.is_finite(), "{metric:?}");
        }
    }
}
