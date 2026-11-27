# Pump.fun Sharpe Sprint

A TypeScript trading bot for the make.fun Pump.fun Sharpe Sprint bounty. It runs a range-trading strategy with a variance governor: on liquid, mature bonding curves whose last hundred trades form a tight range, it buys near the range low only when recent net flow is positive, banks the bounce with a small take-profit, cuts range breaks quickly, and scales stake down after consecutive losses to keep hourly PnL variance — and so the Sharpe ratio — clean.

[![Bounty](https://make.fun/badge/u-jackxyz72-pump-fun-sharpe-sprint-cleanest-03e4f532.svg)](https://make.fun/bounty/u-jackxyz72-pump-fun-sharpe-sprint-cleanest-03e4f532)
[![Rank](https://make.fun/badge/u-jackxyz72-pump-fun-sharpe-sprint-cleanest-03e4f532/prosky1/u-jackxyz72-pump-fun-sharpe-sprint-cleanest-03e4f532-entry/rank.svg)](https://make.fun/bounty/u-jackxyz72-pump-fun-sharpe-sprint-cleanest-03e4f532)
[![Reward](https://make.fun/badge/u-jackxyz72-pump-fun-sharpe-sprint-cleanest-03e4f532/prosky1/u-jackxyz72-pump-fun-sharpe-sprint-cleanest-03e4f532-entry/reward.svg)](https://make.fun/bounty/u-jackxyz72-pump-fun-sharpe-sprint-cleanest-03e4f532)
