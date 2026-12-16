// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2021 Datadog, Inc.

package mapping

import (
	"math"
	"testing"

	"github.com/DataDog/sketches-go/ddsketch/encoding"

	"github.com/stretchr/testify/assert"
)

const (
	testMaxRelativeAccuracy      = 1 - 1e-3
	testMinRelativeAccuracy      = 1e-7
	floatingPointAcceptableError = 1e-12
	multiplier                   = 1 + math.Sqrt2*1e2
)

type testCase struct {
	name                 string
	fromRelativeAccuracy func(relAcc float64) (IndexMapping, error)
}

var testCases = []testCase{
	{name: "Logarithmic", fromRelativeAccuracy: func(relAcc float64) (IndexMapping, error) { return NewLogarithmicMapping(relAcc) }},
	{name: "LinearlyInterpolated", fromRelativeAccuracy: func(relAcc float64) (IndexMapping, error) { return NewLinearlyInterpolatedMapping(relAcc) }},
	{name: "CubicallyInterpolated", fromRelativeAccuracy: func(relAcc float64) (IndexMapping, error) { return NewCubicallyInterpolatedMapping(relAcc) }},
}

func TestLogarithmicMappingEquivalence(t *testing.T) {
	relativeAccuracy := 0.01
	gamma := (1 + relativeAccuracy) / (1 - relativeAccuracy)
	mapping1, _ := NewLogarithmicMapping(relativeAccuracy)
	mapping2, _ := NewLogarithmicMappingWithGamma(gamma, 0)
	assert.True(t, mapping1.Equals(mapping2))
}

func TestLinearlyInterpolatedMappingEquivalence(t *testing.T) {
	gamma := 1.6
	relativeAccuracy := 1 - 2/(1+math.Exp(math.Log2(gamma)))
	mapping1, _ := NewLinearlyInterpolatedMapping(relativeAccuracy)
	mapping2, _ := NewLinearlyInterpolatedMappingWithGamma(gamma, 1/math.Log2(gamma))
	assert.True(t, mapping1.Equals(mapping2))
}

func TestCubicallyInterpolatedMappingEquivalence(t *testing.T) {
	gamma := 1.6
	relativeAccuracy := 1 - 2/(1+math.Exp(7.0/10*math.Log2(gamma)))
	mapping1, _ := NewCubicallyInterpolatedMapping(relativeAccuracy)
	mapping2, _ := NewCubicallyInterpolatedMappingWithGamma(gamma, 0)
	assert.True(t, mapping1.Equals(mapping2))
}

func EvaluateRelativeAccuracy(t *testing.T, expected, actual, relativeAccuracy float64) {
	assert.True(t, expected >= 0)
	assert.True(t, actual >= 0)
	if expected == 0 {
		assert.InDelta(t, actual, 0, floatingPointAcceptableError)
	} else {
		assert.True(t, math.Abs(expected-actual)/expected <= relativeAccuracy+floatingPointAcceptableError)
	}
}

func EvaluateMappingAccuracy(t *testing.T, mapping IndexMapping, relativeAccuracy float64) {
	for value := mapping.MinIndexableValue(); value < mapping.MaxIndexableValue(); value *= multiplier {
		mappedValue := mapping.Value(mapping.Index(value))
		EvaluateRelativeAccuracy(t, value, mappedValue, relativeAccuracy)
	}
	value := mapping.MaxIndexableValue()
	mappedValue := mapping.Value(mapping.Index(value))
	EvaluateRelativeAccuracy(t, value, mappedValue, relativeAccuracy)
}

func TestMappingAccuracy(t *testing.T) {
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			for relativeAccuracy := testMaxRelativeAccuracy; relativeAccuracy >= testMinRelativeAccuracy; relativeAccuracy *= testMaxRelativeAccuracy {
				mapping, _ := testCase.fromRelativeAccuracy(relativeAccuracy)
				EvaluateMappingAccuracy(t, mapping, relativeAccuracy)
			}
		})
	}
}

func TestLowerBound(t *testing.T) {
	testIndexes := []int{2, 10, 25, 100, 10000}
	logMapping, _ := NewLogarithmicMapping(0.01)
	linearMapping, _ := NewLinearlyInterpolatedMapping(0.01)
	cubicalMapping, _ := NewCubicallyInterpolatedMapping(0.01)
	for _, mapping := range []IndexMapping{logMapping, linearMapping, cubicalMapping} {
		for _, i := range testIndexes {
			lowerBound := mapping.LowerBound(i)
			previous := mapping.Value(i - 1)
			next := mapping.Value(i)
			assert.GreaterOrEqual(t, lowerBound, previous)
			assert.GreaterOrEqual(t, next, lowerBound)
		}
	}
}

func TestSerialization(t *testing.T) {
	m, _ := NewCubicallyInterpolatedMapping(1e-2)
	deserializedMapping, err := FromProto(m.ToProto())
	assert.Nil(t, err)
	assert.True(t, m.Equals(deserializedMapping))
}

func TestDeserializationNil(t *testing.T) {
	_, err := FromProto(nil)
	assert.EqualError(t, err, "cannot create IndexMapping from nil protobuf index mapping")
}

func TestEncodeDecodeEquality(t *testing.T) {
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			for relativeAccuracy := testMaxRelativeAccuracy; relativeAccuracy >= testMinRelativeAccuracy; relativeAccuracy *= testMaxRelativeAccuracy {
				mapping, err := testCase.fromRelativeAccuracy(relativeAccuracy)
				assert.NoError(t, err)

				var b []byte
				mapping.Encode(&b)

				flag, err := encoding.DecodeFlag(&b)
				assert.NoError(t, err)
				decoded, err := Decode(&b, flag)

				assert.Equal(t, mapping, decoded)
			}
		})
	}
}

func TestInvalidRelativeAccuracy(t *testing.T) {
	for _, testCase := range testCases {
		// NaN fails every comparison, and accuracies this small round gamma down to 1.
		for _, relativeAccuracy := range []float64{math.NaN(), 0, 1, 1e-17, 1e-300} {
			m, err := testCase.fromRelativeAccuracy(relativeAccuracy)
			assert.Error(t, err, "%s: relative accuracy %v", testCase.name, relativeAccuracy)
			assert.Nil(t, m, "%s: relative accuracy %v", testCase.name, relativeAccuracy)
		}
	}
}

func TestInvalidGammaOrIndexOffset(t *testing.T) {
	constructors := map[string]func(gamma, indexOffset float64) (IndexMapping, error){
		"Logarithmic":           func(g, o float64) (IndexMapping, error) { return NewLogarithmicMappingWithGamma(g, o) },
		"LinearlyInterpolated":  func(g, o float64) (IndexMapping, error) { return NewLinearlyInterpolatedMappingWithGamma(g, o) },
		"CubicallyInterpolated": func(g, o float64) (IndexMapping, error) { return NewCubicallyInterpolatedMappingWithGamma(g, o) },
	}
	for name, newMapping := range constructors {
		for _, params := range [][2]float64{
			{math.NaN(), 0},
			{math.Inf(1), 0},
			{1.02, math.NaN()},
			{1.02, math.Inf(1)},
			{1.02, math.Inf(-1)},
		} {
			_, err := newMapping(params[0], params[1])
			assert.Error(t, err, "%s: gamma %v, index offset %v", name, params[0], params[1])
		}
	}
}
