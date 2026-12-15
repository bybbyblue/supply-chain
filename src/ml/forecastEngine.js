// src/ml/forecastEngine.js
// Time-Series Demand Forecasting & Strict Temporal Backtesting Engine (Zero External Dependencies)
// Compares Baseline (7-Day Moving Average) vs Additive Holt-Winters Seasonal + Payday Feature Regression

function addDays(baseDateStr, offsetDays) {
  const [y, m, d] = baseDateStr.split("-").map(Number);
  const dt = new Date(Date.UTC(y, m - 1, d));
  dt.setUTCDate(dt.getUTCDate() + offsetDays);
  const yyyy = dt.getUTCFullYear();
  const mm = String(dt.getUTCMonth() + 1).padStart(2, "0");
  const dd = String(dt.getUTCDate()).padStart(2, "0");
  return `${yyyy}-${mm}-${dd}`;
}

function isPaydayDate(dateStr) {
  const dom = Number(dateStr.split("-")[2]);
  return dom >= 25 || dom <= 2 ? 1 : 0;
}

/**
 * Compute standard forecasting accuracy metrics on actual vs predicted arrays
 */
function computeAccuracyMetrics(actuals, predictions) {
  const n = Math.min(actuals.length, predictions.length);
  if (n === 0) return { wape: 0, mape: 0, rmse: 0, residualStd: 0 };

  let sumAbsErr = 0;
  let sumActual = 0;
  let sumPctErr = 0;
  let pctCount = 0;
  let sumSqErr = 0;
  const residuals = [];

  for (let i = 0; i < n; i++) {
    const a = Number(actuals[i]) || 0;
    const p = Math.max(0, Number(predictions[i]) || 0);
    const err = a - p;
    residuals.push(err);
    sumAbsErr += Math.abs(err);
    sumActual += Math.abs(a);
    sumSqErr += err * err;
    if (a > 0) {
      sumPctErr += Math.abs(err) / a;
      pctCount++;
    }
  }

  const meanRes = residuals.reduce((s, x) => s + x, 0) / n;
  const variance = residuals.reduce((s, x) => s + (x - meanRes) ** 2, 0) / Math.max(1, n - 1);

  return {
    wape: Number(((sumAbsErr / Math.max(1e-6, sumActual)) * 100).toFixed(2)),
    mape: Number(((pctCount > 0 ? sumPctErr / pctCount : 0) * 100).toFixed(2)),
    rmse: Number(Math.sqrt(sumSqErr / n).toFixed(2)),
    residualStd: Number(Math.sqrt(variance).toFixed(2))
  };
}

/**
 * Baseline Model: 7-Day Moving Average
 */
function forecastBaselineMA7(trainRecords, horizon) {
  const window = trainRecords.slice(-7);
  const avg = window.reduce((s, r) => s + Number(r.order_qty), 0) / Math.max(1, window.length);
  return Array.from({ length: horizon }, () => Number(Math.max(0, avg).toFixed(2)));
}

/**
 * ML/Statistical Model: Additive Holt-Winters Triple Exponential Smoothing (Period = 7)
 * enhanced with OLS Payday / End-of-Month Promotional Lift estimation
 */
function fitAndForecastHoltWintersPayday(trainRecords, horizon, { alpha = 0.25, beta = 0.05, gamma = 0.25 } = {}) {
  const m = 7;
  const n = trainRecords.length;
  if (n < m * 2) {
    return {
      forecasts: forecastBaselineMA7(trainRecords, horizon),
      fitted: trainRecords.map(r => Number(r.order_qty)),
      paydayLift: 0
    };
  }

  // Step 1: Estimate Payday Promo Lift from training set only (strictly avoiding data leakage)
  const paydayVals = [];
  const normalVals = [];
  for (const r of trainRecords) {
    const isPay = r.is_payday_window !== undefined ? Number(r.is_payday_window) : isPaydayDate(r.demand_date);
    if (isPay) paydayVals.push(Number(r.order_qty));
    else normalVals.push(Number(r.order_qty));
  }
  const meanPay = paydayVals.length ? paydayVals.reduce((s, x) => s + x, 0) / paydayVals.length : 0;
  const meanNorm = normalVals.length ? normalVals.reduce((s, x) => s + x, 0) / normalVals.length : 0;
  // Shrinkage factor 0.85 prevents overfitting promo lift on noisy SKUs
  const paydayLift = paydayVals.length >= 4 && normalVals.length >= 10
    ? Number((Math.max(0, meanPay - meanNorm) * 0.85).toFixed(2))
    : 0;

  // Step 2: De-promo series for clean Holt-Winters Level + Trend + Weekly Seasonality decomposition
  const yClean = trainRecords.map(r => {
    const isPay = r.is_payday_window !== undefined ? Number(r.is_payday_window) : isPaydayDate(r.demand_date);
    return Math.max(0.5, Number(r.order_qty) - (isPay ? paydayLift : 0));
  });

  // Initialize Level (L), Trend (T), and 7-day Seasonal Indices (S)
  const firstWeekAvg = yClean.slice(0, m).reduce((s, x) => s + x, 0) / m;
  const secondWeekAvg = yClean.slice(m, m * 2).reduce((s, x) => s + x, 0) / m;

  let level = firstWeekAvg;
  let trend = (secondWeekAvg - firstWeekAvg) / m;
  const seasonals = new Array(m).fill(0);
  for (let i = 0; i < m; i++) {
    seasonals[i] = yClean[i] - firstWeekAvg;
  }

  const fitted = [];
  for (let t = 0; t < n; t++) {
    const sIdx = t % m;
    const isPay = trainRecords[t].is_payday_window !== undefined
      ? Number(trainRecords[t].is_payday_window)
      : isPaydayDate(trainRecords[t].demand_date);

    const predClean = level + trend + seasonals[sIdx];
    fitted.push(Math.max(0, predClean + (isPay ? paydayLift : 0)));

    const prevLevel = level;
    level = alpha * (yClean[t] - seasonals[sIdx]) + (1 - alpha) * (level + trend);
    trend = beta * (level - prevLevel) + (1 - beta) * trend;
    seasonals[sIdx] = gamma * (yClean[t] - level) + (1 - gamma) * seasonals[sIdx];
  }

  // Step 3: Project multi-step horizon with damped trend (phi = 0.96) + payday feature
  const lastDate = trainRecords[n - 1].demand_date;
  const forecasts = [];
  const phi = 0.96;
  let dampedSum = 0;

  for (let h = 1; h <= horizon; h++) {
    dampedSum += phi ** h;
    const fDate = addDays(lastDate, h);
    const sIdx = (n + h - 1) % m;
    const isPay = isPaydayDate(fDate);
    const rawForecast = level + dampedSum * trend + seasonals[sIdx] + (isPay ? paydayLift : 0);
    forecasts.push(Number(Math.max(0, rawForecast).toFixed(2)));
  }

  return { forecasts, fitted, paydayLift };
}

/**
 * Full Time-Series Backtest + 30-Day Production Forecast
 *
 * Leakage-free 3-way temporal split:
 *   [ fit ............ ][ validation (valDays) ][ test (testDays) ]
 *   - Hyperparameters (alpha, beta, gamma) and the champion model are selected on the VALIDATION window only.
 *   - The chosen configuration is refit on fit+validation and scored ONCE on the untouched TEST window.
 *   - Reported WAPE / MAPE / RMSE / improvement_pct therefore reflect true out-of-sample accuracy.
 */
function backtestAndForecastSKU(dailyRecords, { testDays = 28, valDays = 28, horizon = 30 } = {}) {
  const sorted = [...dailyRecords].sort((a, b) => a.demand_date.localeCompare(b.demand_date));
  if (sorted.length < testDays + 21) {
    throw new Error(`Insufficient history for time-series backtest: need at least ${testDays + 21} days`);
  }

  const splitIdx = sorted.length - testDays;
  const trainSet = sorted.slice(0, splitIdx); // fit + validation
  const testSet = sorted.slice(splitIdx);     // untouched holdout
  const testActuals = testSet.map(r => Number(r.order_qty));

  // Shrink validation window on short histories so the fit window keeps >= 3 weekly cycles
  const effectiveValDays = Math.max(7, Math.min(valDays, trainSet.length - 21));
  const fitSet = trainSet.slice(0, trainSet.length - effectiveValDays);
  const valSet = trainSet.slice(trainSet.length - effectiveValDays);
  const valActuals = valSet.map(r => Number(r.order_qty));

  // 1. Hyperparameter Grid Search on Holt-Winters + Payday — scored on VALIDATION only
  const alphaGrid = [0.15, 0.25, 0.35];
  const betaGrid = [0.02, 0.06];
  const gammaGrid = [0.15, 0.30];

  let bestParams = { alpha: 0.25, beta: 0.05, gamma: 0.25 };
  let bestValMetrics = null;

  for (const alpha of alphaGrid) {
    for (const beta of betaGrid) {
      for (const gamma of gammaGrid) {
        const res = fitAndForecastHoltWintersPayday(fitSet, effectiveValDays, { alpha, beta, gamma });
        const metrics = computeAccuracyMetrics(valActuals, res.forecasts);
        if (!bestValMetrics || metrics.wape < bestValMetrics.wape) {
          bestValMetrics = metrics;
          bestParams = { alpha, beta, gamma };
        }
      }
    }
  }

  // Champion selection is also decided on VALIDATION (never on test)
  const baselineValMetrics = computeAccuracyMetrics(valActuals, forecastBaselineMA7(fitSet, effectiveValDays));
  const mlIsChampion = bestValMetrics.wape <= baselineValMetrics.wape;
  const winningModel = mlIsChampion
    ? "Holt-Winters Seasonal + Payday Feature"
    : "Baseline 7-Day Moving Average";

  // 2. Refit both models on fit+validation and score ONCE on the untouched TEST window
  const baselineMetrics = computeAccuracyMetrics(testActuals, forecastBaselineMA7(trainSet, testDays));
  const mlTestRun = fitAndForecastHoltWintersPayday(trainSet, testDays, bestParams);
  const bestMetrics = computeAccuracyMetrics(testActuals, mlTestRun.forecasts);
  const bestPaydayLift = mlTestRun.paydayLift;

  const improvementPct = baselineMetrics.wape > 0
    ? Number((((baselineMetrics.wape - bestMetrics.wape) / baselineMetrics.wape) * 100).toFixed(2))
    : 0;

  // 3. Refit on 100% of historical observations to forecast the next 30 days
  const prodBaseline = forecastBaselineMA7(sorted, horizon);
  const prodML = fitAndForecastHoltWintersPayday(sorted, horizon, bestParams);

  const lastDate = sorted[sorted.length - 1].demand_date;
  // Out-of-sample forecast error (test RMSE) drives both the 95% band and MRP safety stock sigma
  const residStd = Math.max(1, bestMetrics.rmse);

  const dailyForecasts = [];
  for (let h = 1; h <= horizon; h++) {
    const forecastDate = addDays(lastDate, h);
    const mlQty = prodML.forecasts[h - 1];
    const maQty = prodBaseline[h - 1];
    // Horizon-widening 95% confidence band
    const margin95 = 1.96 * residStd * Math.sqrt(1 + (h - 1) / horizon);

    dailyForecasts.push({
      forecast_date: forecastDate,
      horizon_day: h,
      baseline_ma_qty: maQty,
      ml_forecast_qty: mlQty,
      lower_ci_95: Number(Math.max(0, mlQty - margin95).toFixed(2)),
      upper_ci_95: Number((mlQty + margin95).toFixed(2))
    });
  }

  // Empirical daily demand mean & standard deviation over trailing 30 days (for MRP Safety Stock)
  const trailing30 = sorted.slice(-30).map(r => Number(r.order_qty));
  const mean30 = trailing30.reduce((s, x) => s + x, 0) / trailing30.length;
  const var30 = trailing30.reduce((s, x) => s + (x - mean30) ** 2, 0) / Math.max(1, trailing30.length - 1);
  const forecastMean30 = dailyForecasts.reduce((s, f) => s + f.ml_forecast_qty, 0) / dailyForecasts.length;

  return {
    backtest: {
      train_days: trainSet.length,
      fit_days: fitSet.length,
      validation_days: valSet.length,
      test_days: testSet.length,
      baseline_val_wape: baselineValMetrics.wape,
      ml_val_wape: bestValMetrics.wape,
      baseline_wape: baselineMetrics.wape,
      ml_wape: bestMetrics.wape,
      baseline_mape: baselineMetrics.mape,
      ml_mape: bestMetrics.mape,
      baseline_rmse: baselineMetrics.rmse,
      ml_rmse: bestMetrics.rmse,
      improvement_pct: improvementPct,
      winning_model: winningModel,
      alpha_param: bestParams.alpha,
      beta_param: bestParams.beta,
      gamma_param: bestParams.gamma,
      payday_lift: bestPaydayLift
    },
    stats: {
      avgDailyForecast: Number(forecastMean30.toFixed(2)),
      demandStdDev: Number(Math.sqrt(var30).toFixed(2)),
      forecastResidualStd: residStd
    },
    dailyForecasts
  };
}

module.exports = {
  computeAccuracyMetrics,
  forecastBaselineMA7,
  fitAndForecastHoltWintersPayday,
  backtestAndForecastSKU
};
