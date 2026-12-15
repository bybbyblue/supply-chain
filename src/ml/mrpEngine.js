// src/ml/mrpEngine.js
// SAP S/4HANA Stochastic MRP Engine (MD01 / MD04 / ME51N Auto-PR Logic)
// Incorporates BOTH Forecast-Error Variability (sigma_D = out-of-sample forecast RMSE)
// & Actual Vendor Lead Time Variability (sigma_LT from MSEG 101 GR date - EKKO PO date)

const Z_TABLE = {
  "0.85": 1.036,
  "0.90": 1.282,
  "0.95": 1.645,
  "0.975": 1.96,
  "0.98": 2.054,
  "0.99": 2.326,
  "0.995": 2.576
};

/**
 * Standard normal quantile Z_alpha for a target Cycle Service Level (0.50 < p < 0.999)
 */
function getZScore(serviceLevel = 0.95) {
  const key = String(serviceLevel);
  if (Z_TABLE[key]) return Z_TABLE[key];

  const p = Math.min(0.999, Math.max(0.501, Number(serviceLevel) || 0.95));
  // Beasley-Springer-Moro / Abramowitz-Stegun rational approximation for upper tail
  const q = 1 - p;
  const t = Math.sqrt(-2 * Math.log(q));
  const c0 = 2.515517;
  const c1 = 0.802853;
  const c2 = 0.010328;
  const d1 = 1.432788;
  const d2 = 0.189269;
  const d3 = 0.001308;
  const z = t - (c0 + c1 * t + c2 * t * t) / (1 + d1 * t + d2 * t * t + d3 * t * t * t);
  return Number(z.toFixed(3));
}

/**
 * Calculate Dynamic Safety Stock (MARC.EISBE), Reorder Point (MARC.MINBE),
 * Net Requirements Position, Stock Health Status, and Recommended Auto-PR Quantity (EBAN.MENGE)
 */
function calculateStochasticMRP({
  labstUnrestricted,
  insmeQuality = 0,
  spemeBlocked = 0,
  openPoQty = 0,
  openPrQty = 0,
  avgDailyForecast,
  demandStdDev,
  actualLeadMean,
  actualLeadStd = 0,
  minLotSize = 1,
  serviceLevel = 0.95,
  targetCoverDays = 14
}) {
  const dBar = Math.max(0.1, Number(avgDailyForecast) || 0.1);
  const sigmaD = Math.max(0, Number(demandStdDev) || 0);
  const ltMean = Math.max(1, Number(actualLeadMean) || 1);
  const sigmaLT = Math.max(0, Number(actualLeadStd) || 0);
  const labst = Math.max(0, Number(labstUnrestricted) || 0);
  const openPo = Math.max(0, Number(openPoQty) || 0);
  const openPr = Math.max(0, Number(openPrQty) || 0);
  const bstmi = Math.max(1, Number(minLotSize) || 1);

  const zScore = getZScore(serviceLevel);

  // Stochastic Safety Stock Formula:
  // EISBE = Z * sqrt( LT_mean * sigma_D^2 + D_bar^2 * sigma_LT^2 )
  const combinedVariance = ltMean * (sigmaD ** 2) + (dBar ** 2) * (sigmaLT ** 2);
  const dynamicEisbe = Math.ceil(zScore * Math.sqrt(combinedVariance));

  // Reorder Point Formula:
  // MINBE = (D_bar * LT_mean) + EISBE
  const demandDuringLeadTime = dBar * ltMean;
  const dynamicMinbe = Math.ceil(demandDuringLeadTime + dynamicEisbe);

  // SAP Net Available Stock Equation (MD04)
  const netAvailableQty = Number((labst + openPo + openPr).toFixed(1));
  const daysOfSupply = Number((labst / dBar).toFixed(1));

  // Classify Inventory Health
  let stockStatus = "HEALTHY";
  if (labst <= dynamicEisbe || daysOfSupply <= ltMean) {
    stockStatus = "CRITICAL_STOCKOUT_RISK";
  } else if (netAvailableQty <= dynamicMinbe) {
    stockStatus = "BELOW_ROP";
  } else if (daysOfSupply >= 45) {
    stockStatus = "EXCESS_OVERSTOCK";
  }

  // Auto-PR Quantity (EBAN.MENGE) when Net Available Stock <= Dynamic Reorder Point
  let recommendedPrQty = 0;
  if (netAvailableQty <= dynamicMinbe) {
    const orderUpToLevel = Math.ceil(dBar * (ltMean + targetCoverDays) + dynamicEisbe);
    const rawShortfall = Math.max(0, orderUpToLevel - netAvailableQty);
    // Respect SAP Minimum Lot Size (MARC.BSTMI) and round up to neat packs of 10
    const rounded = Math.ceil(Math.max(bstmi, rawShortfall) / 10) * 10;
    recommendedPrQty = rounded;
  }

  return {
    zScore,
    serviceLevel,
    labstUnrestricted: labst,
    insmeQuality: Number(insmeQuality) || 0,
    spemeBlocked: Number(spemeBlocked) || 0,
    openPoQty: openPo,
    openPrQty: openPr,
    netAvailableQty,
    dynamicEisbe,
    dynamicMinbe,
    daysOfSupply,
    stockStatus,
    recommendedPrQty
  };
}

module.exports = {
  getZScore,
  calculateStochasticMRP
};
