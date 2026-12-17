# =============================================================================
# Trade Compliance & Exception-Routing Batch Pipeline (R)
# Purpose: Ingest raw shipment manifests, apply deterministic regulatory rules
#          (HTS, EIN, 19 CFR 149.2 ISF 10+2, Hazmat), estimate CO2e, and route
#          shipments to AUTO_CLEAR, SPECIALIST, or URGENT_HOLD queues.
# =============================================================================

library(dplyr)
library(stringr)
library(jsonlite)

# 1. Sample Manifest Ingestion (replace with read.csv("shipments.csv") in prod)
shipments <- tibble(
  id        = c("FLX-1041", "FLX-1042", "FLX-1043", "FLX-1044", "FLX-1045", "FLX-1046"),
  commodity = c("Organic Cotton Sweaters", "Lithium-Ion Battery Pack UN3480",
                "Hydraulic Steel Sensors", "LED Display Panels",
                "Flammable Industrial Solvent", "Aluminum Extrusions"),
  hs_code   = c("6110.20.2069", "8507.60.0020", "", "8528.52.0000", "3814.00.5090", "7604.21.0000"),
  ein       = c("13-7740192", "94-3829102", "", "82-1940331", "", "45-9921041"),
  isf_filed = c(TRUE, TRUE, FALSE, TRUE, FALSE, TRUE),
  weight_kg = c(4200, 12400, 3100, 8900, 6500, 18000),
  value_usd = c(42000, 84500, 19800, 112000, 27400, 63000),
  lane_km   = c(6100, 10500, 10500, 19800, 8600, 10500)
)

# 2. Automated Compliance Scoring & Emissions Modeling
OCEAN_EF_KG_PER_TON_KM <- 0.016  # GLEC-aligned average ocean container factor

routed_shipments <- shipments %>%
  mutate(
    missing_hts = !str_detect(hs_code, "^\\d{4}\\.\\d{2}"),
    missing_ein = !str_detect(ein, "^\\d{2}-\\d{7}$"),
    isf_overdue = !isf_filed,
    hazmat_flag = str_detect(str_to_lower(commodity), "lithium|un3480|battery|flammable|solvent|hazmat"),

    # Deterministic risk score (capped at 100)
    risk_score = pmin(100, (missing_hts * 30) + (missing_ein * 25) + (isf_overdue * 30) + (hazmat_flag * 20)),

    # Automated queue routing
    queue_route = case_when(
      risk_score >= 50 ~ "URGENT_HOLD",
      risk_score >= 20 ~ "SPECIALIST",
      TRUE             ~ "AUTO_CLEAR"
    ),

    # Per-shipment emissions estimate
    co2e_kg = round((weight_kg / 1000) * lane_km * OCEAN_EF_KG_PER_TON_KM)
  ) %>%
  arrange(desc(risk_score))

# 3. Export Artifacts for Downstream Automation / BI / Webhooks
write.csv(routed_shipments, "routed_shipments.csv", row.names = FALSE)

exceptions_payload <- list(
  pipeline = "flexport_rdp_compliance_automation_v2",
  generated_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%SZ", tz = "UTC"),
  summary = list(
    total_shipments = nrow(routed_shipments),
    auto_cleared = sum(routed_shipments$queue_route == "AUTO_CLEAR"),
    isf_penalty_exposure_usd = sum(routed_shipments$isf_overdue) * 5000
  ),
  escalations = routed_shipments %>% filter(queue_route != "AUTO_CLEAR")
)

write_json(exceptions_payload, "exceptions_payload.json", pretty = TRUE, auto_unbox = TRUE)
print(routed_shipments %>% select(id, queue_route, risk_score, co2e_kg))
