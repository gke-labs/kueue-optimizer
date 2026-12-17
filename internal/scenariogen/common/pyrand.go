// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package common

import (
	"math"
	"math/bits"
	"strconv"
)

const (
	mtN         = 624
	mtM         = 397
	mtMatrixA   = 0x9908b0df
	mtUpperMask = 0x80000000
	mtLowerMask = 0x7fffffff

	// nvMagicConst matches CPython Lib/random.py NV_MAGICCONST = 4 * exp(-0.5) / sqrt(2.0).
	nvMagicConst = 1.7155277699214135
)

var mtMag01 = [2]uint32{0, mtMatrixA}

// PyRand is a bit-exact Go port of CPython 3.x's random.Random (MT19937).
type PyRand struct {
	mt    [mtN]uint32
	index int
}

// NewPyRand returns a PyRand seeded identically to CPython's random.Random(seed).
func NewPyRand(seed int64) *PyRand {
	r := &PyRand{}
	r.SeedInt(seed)
	return r
}

func (r *PyRand) initGenrand(s uint32) {
	r.mt[0] = s
	for mti := 1; mti < mtN; mti++ {
		r.mt[mti] = 1812433253*(r.mt[mti-1]^(r.mt[mti-1]>>30)) + uint32(mti)
	}
	r.index = mtN
}

// SeedUint32s initializes MT19937 via CPython's init_by_array.
func (r *PyRand) SeedUint32s(key []uint32) {
	if len(key) == 0 {
		key = []uint32{0}
	}
	r.initGenrand(19650218)
	i, j := 1, 0
	k := mtN
	if len(key) > k {
		k = len(key)
	}
	for ; k > 0; k-- {
		r.mt[i] = (r.mt[i] ^ ((r.mt[i-1] ^ (r.mt[i-1] >> 30)) * 1664525)) + key[j] + uint32(j)
		i++
		j++
		if i >= mtN {
			r.mt[0] = r.mt[mtN-1]
			i = 1
		}
		if j >= len(key) {
			j = 0
		}
	}
	for k = mtN - 1; k > 0; k-- {
		r.mt[i] = (r.mt[i] ^ ((r.mt[i-1] ^ (r.mt[i-1] >> 30)) * 1566083941)) - uint32(i)
		i++
		if i >= mtN {
			r.mt[0] = r.mt[mtN-1]
			i = 1
		}
	}
	r.mt[0] = 0x80000000
}

// SeedInt seeds PyRand identically to CPython's random.Random.seed(int).
func (r *PyRand) SeedInt(seed int64) {
	var mag uint64
	if seed < 0 {
		mag = uint64(-(seed + 1)) + 1
	} else {
		mag = uint64(seed)
	}
	if mag == 0 {
		r.SeedUint32s([]uint32{0})
		return
	}
	var key []uint32
	for mag > 0 {
		key = append(key, uint32(mag&0xffffffff))
		mag >>= 32
	}
	r.SeedUint32s(key)
}

// Uint32 returns the next tempered 32-bit unsigned integer (genrand_uint32).
func (r *PyRand) Uint32() uint32 {
	if r.index >= mtN {
		var kk int
		for kk = 0; kk < mtN-mtM; kk++ {
			y := (r.mt[kk] & mtUpperMask) | (r.mt[kk+1] & mtLowerMask)
			r.mt[kk] = r.mt[kk+mtM] ^ (y >> 1) ^ mtMag01[y&1]
		}
		for ; kk < mtN-1; kk++ {
			y := (r.mt[kk] & mtUpperMask) | (r.mt[kk+1] & mtLowerMask)
			r.mt[kk] = r.mt[kk+(mtM-mtN)] ^ (y >> 1) ^ mtMag01[y&1]
		}
		y := (r.mt[mtN-1] & mtUpperMask) | (r.mt[0] & mtLowerMask)
		r.mt[mtN-1] = r.mt[mtM-1] ^ (y >> 1) ^ mtMag01[y&1]
		r.index = 0
	}
	y := r.mt[r.index]
	r.index++
	y ^= y >> 11
	y ^= (y << 7) & 0x9d2c5680
	y ^= (y << 15) & 0xefc60000
	y ^= y >> 18
	return y
}

// Random returns a 53-bit precision float64 in [0.0, 1.0) matching CPython's genrand_res53.
func (r *PyRand) Random() float64 {
	a := r.Uint32() >> 5
	b := r.Uint32() >> 6
	// Explicit float64(...) forbids arm64 FMA contraction for cross-architecture parity.
	return (float64(float64(a)*67108864.0) + float64(b)) * (1.0 / 9007199254740992.0)
}

// GetRandBits returns a k-bit unsigned integer (0 <= k <= 32), matching CPython's getrandbits.
func (r *PyRand) GetRandBits(k int) uint32 {
	if k <= 0 {
		return 0
	}
	if k >= 32 {
		return r.Uint32()
	}
	return r.Uint32() >> (32 - k)
}

// RandBelow returns a random int in [0, n) matching CPython's _randbelow_with_getrandbits.
func (r *PyRand) RandBelow(n int) int {
	if n <= 0 {
		return 0
	}
	k := bits.Len(uint(n))
	for {
		v := int(r.GetRandBits(k))
		if v < n {
			return v
		}
	}
}

// Uniform returns a + (b - a) * r.Random(), matching CPython's random.Random.uniform.
func (r *PyRand) Uniform(a, b float64) float64 {
	// Explicit float64(...) forbids arm64 FMA contraction so results match CPython across architectures.
	return a + float64((b-a)*r.Random())
}

// NormalVariate returns a normally distributed float64 using CPython's Kinderman-Monahan method.
func (r *PyRand) NormalVariate(mu, sigma float64) float64 {
	for {
		u1 := r.Random()
		u2 := 1.0 - r.Random()
		z := nvMagicConst * (u1 - 0.5) / u2
		zz := z * z / 4.0
		if zz <= -math.Log(u2) {
			// Explicit float64(...) forbids arm64 FMA contraction so results match CPython across architectures.
			return mu + float64(z*sigma)
		}
	}
}

// LognormVariate returns math.Exp(r.NormalVariate(mu, sigma)), matching CPython's lognormvariate.
func (r *PyRand) LognormVariate(mu, sigma float64) float64 {
	return math.Exp(r.NormalVariate(mu, sigma))
}

// Shuffle shuffles s in place using CPython's Fisher-Yates loop.
func Shuffle[T any](r *PyRand, s []T) {
	for i := len(s) - 1; i >= 1; i-- {
		j := r.RandBelow(i + 1)
		s[i], s[j] = s[j], s[i]
	}
}

// Choice returns a single uniformly chosen element from non-empty slice s.
func Choice[T any](r *PyRand, s []T) T {
	return s[r.RandBelow(len(s))]
}

// ChoicesOne returns a single weighted draw from pop matching CPython's
// random.Random.choices(pop, weights=weights, k=1)[0].
func ChoicesOne[T any](r *PyRand, pop []T, weights []float64) T {
	n := len(pop)
	cum := make([]float64, n)
	acc := 0.0
	for i, w := range weights {
		acc += w
		cum[i] = acc
	}
	total := cum[n-1] + 0.0
	target := r.Random() * total
	lo, hi := 0, n-1
	for lo < hi {
		mid := (lo + hi) / 2
		if target < cum[mid] {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return pop[lo]
}

// RoundDecimal rounds v to digits fractional decimal places using round-half-to-even,
// matching CPython's built-in round(float, ndigits).
func RoundDecimal(v float64, digits int) float64 {
	s := strconv.FormatFloat(v, 'f', digits, 64)
	out, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return v
	}
	return out
}
