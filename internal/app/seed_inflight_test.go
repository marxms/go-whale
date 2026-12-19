package app

import "testing"

func TestSeedInFlightTracksScopeAndClears(t *testing.T) {
	var tracker seedInFlight
	if tracker.IsSeeding("binance", "future", "STAR/USDT") {
		t.Fatal("empty tracker reported seeding")
	}
	tracker.Begin("binance", "future", "STAR/USDT")
	tracker.Begin("binance", "future", "STAR/USDT")
	if !tracker.IsSeeding("binance", "future", "star/usdt") {
		t.Fatal("marked symbol not found (normalization/scope key mismatch)")
	}
	if !tracker.IsSeeding("binance", "future", "STAR/USDT") {
		t.Fatal("normalized alias did not resolve to the same seed entry")
	}
	if tracker.IsSeeding("binance", "spot", "STAR/USDT") {
		t.Fatal("seed tracker leaked across scopes")
	}
	tracker.End("binance", "future", "STAR/USDT")
	if !tracker.IsSeeding("binance", "future", "STAR/USDT") {
		t.Fatal("second owner cleared a seed still in flight")
	}
	tracker.End("binance", "future", "STAR/USDT")
	if tracker.IsSeeding("binance", "future", "STAR/USDT") {
		t.Fatal("cleared seed still reported in flight")
	}
}
