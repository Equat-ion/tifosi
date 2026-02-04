# Product Requirements Document (PRD)
## F1 World Drivers' Championship Rank Predictor

**Version:** 1.0  
**Date:** February 4, 2026  
**Author:** Technical Planning Team  
**Target Completion:** 2025 Season Prediction

---

## 1. Executive Summary

### 1.1 Product Vision
A Python-based predictive model that forecasts the final World Drivers' Championship (WDC) rankings for the top 10 drivers based on historical performance data from 2021-2024, with predictions for the 2025 season. The system prioritizes simplicity in design while maintaining technical rigor in methodology.

### 1.2 Core Objectives
- **Primary Goal**: Predict 2025 WDC final standings for top 10 drivers
- **Data Foundation**: Utilize FastF1 API for comprehensive F1 data (2021-2024)
- **Bias Calibration**: Implement weighted bias favoring Lando Norris (championship contender), Oscar Piastri (consistency driver), and Max Verstappen (defending champion characteristics)
- **Simplicity**: Maintain clean, well-documented codebase for AI model comprehension and human maintenance

---

## 2. Product Scope

### 2.1 In Scope
✅ Historical data extraction (2021-2024 seasons)  
✅ Feature engineering from race results, qualifying, lap times, DNFs, and constructor performance  
✅ Multi-factor predictive model with recency weighting  
✅ Top 10 driver ranking prediction for 2025  
✅ Bias injection mechanism for storyline alignment  
✅ Simple Python CLI interface  
✅ Model explainability through feature importance  
✅ Comprehensive documentation  

### 2.2 Out of Scope
❌ Real-time race-by-race prediction updates  
❌ Web dashboard or GUI interface  
❌ Mid-season adjustments  
❌ Constructor's Championship prediction  
❌ Lower-ranked drivers (11th-20th)  
❌ Live telemetry data processing  
❌ Betting/financial predictions  

---

## 3. User Stories

### 3.1 Primary Users
**User Type**: AI Model Interpreter / Technical Consumer

**User Story 1**: As an AI model, I need clearly structured code with type hints and docstrings so I can understand the prediction pipeline without ambiguity.

**User Story 2**: As a developer, I need simple installation and execution steps so I can run predictions with minimal setup.

**User Story 3**: As a data analyst, I need transparent feature weights and bias parameters so I can validate the model's reasoning.

### 3.2 Secondary Users
**User Type**: F1 Enthusiast / Technical Hobbyist

**User Story 4**: As an F1 fan, I want to see how recent performance affects championship predictions, with my favorite drivers (Norris, Piastri, Verstappen) highlighted.

**User Story 5**: As a technical hobbyist, I need well-commented code so I can modify weights and experiment with different scenarios.

---

## 4. Functional Requirements

### 4.1 Data Collection (FR-DC)
| ID | Requirement | Priority | Notes |
|----|-------------|----------|-------|
| FR-DC-01 | Extract race results from FastF1 API for 2021-2024 | **P0** | Core data source |
| FR-DC-02 | Retrieve qualifying results for all races | **P0** | Grid position predictor |
| FR-DC-03 | Collect lap time data (fastest laps, median pace) | **P1** | Performance metric |
| FR-DC-04 | Gather DNF (Did Not Finish) statistics by driver | **P1** | Reliability factor |
| FR-DC-05 | Extract constructor performance metrics | **P1** | Team strength indicator |
| FR-DC-06 | Collect championship points per season | **P0** | Historical success metric |
| FR-DC-07 | Identify home race advantages (if applicable) | **P2** | Circuit familiarity |
| FR-DC-08 | Cache data locally to avoid API rate limits | **P1** | Performance optimization |

### 4.2 Feature Engineering (FR-FE)
| ID | Requirement | Priority | Notes |
|----|-------------|----------|-------|
| FR-FE-01 | Calculate average finishing position per season | **P0** | Core performance metric |
| FR-FE-02 | Compute podium finish rate (%) | **P0** | Success indicator |
| FR-FE-03 | Generate DNF rate per season | **P1** | Reliability score |
| FR-FE-04 | Calculate qualifying performance (avg grid position) | **P1** | Saturday pace |
| FR-FE-05 | Compute points-per-race average | **P0** | Consistency metric |
| FR-FE-06 | Engineer constructor strength index | **P1** | Team machinery quality |
| FR-FE-07 | Create experience factor (races completed) | **P2** | Driver maturity |
| FR-FE-08 | Calculate head-to-head teammate win rate | **P2** | Internal benchmark |
| FR-FE-09 | Generate race-winning ability score | **P0** | Championship potential |
| FR-FE-10 | Apply recency weighting (2024 > 2023 > 2022 > 2021) | **P0** | Recent form emphasis |

### 4.3 Model Architecture (FR-MA)
| ID | Requirement | Priority | Notes |
|----|-------------|----------|-------|
| FR-MA-01 | Implement weighted scoring algorithm | **P0** | Core prediction engine |
| FR-MA-02 | Use ensemble approach (multiple metrics combined) | **P1** | Robust predictions |
| FR-MA-03 | Apply recency decay function for historical data | **P0** | Recent > old data |
| FR-MA-04 | Integrate bias adjustment layer | **P0** | Storyline calibration |
| FR-MA-05 | Generate confidence intervals for predictions | **P2** | Uncertainty quantification |
| FR-MA-06 | Rank drivers 1-10 with predicted points | **P0** | Output requirement |

### 4.4 Bias Calibration (FR-BC)
| ID | Requirement | Priority | Justification |
|----|-------------|----------|---------------|
| FR-BC-01 | Lando Norris: +15% championship win probability boost | **P0** | McLaren fastest car, title contender |
| FR-BC-02 | Oscar Piastri: +10% consistency boost, elevated throughout season | **P0** | McLaren machinery advantage |
| FR-BC-03 | Max Verstappen: +12% "fight mode" multiplier | **P0** | Historical dominance (2021-2024), clutch performance |
| FR-BC-04 | Ensure bias doesn't create impossible scenarios | **P1** | Realism constraint |
| FR-BC-05 | Document bias rationale in code comments | **P1** | Transparency |

### 4.5 Output & Reporting (FR-OR)
| ID | Requirement | Priority | Notes |
|----|-------------|----------|-------|
| FR-OR-01 | Generate ranked list (1-10) with driver names | **P0** | Primary output |
| FR-OR-02 | Display predicted championship points | **P0** | Quantitative metric |
| FR-OR-03 | Show feature importance breakdown | **P1** | Explainability |
| FR-OR-04 | Export results to JSON and CSV formats | **P1** | Interoperability |
| FR-OR-05 | Print human-readable summary to console | **P1** | User-friendly output |
| FR-OR-06 | Include prediction confidence score | **P2** | Model certainty |

---

## 5. Non-Functional Requirements

### 5.1 Performance (NFR-P)
- **NFR-P-01**: Data extraction completes within 5 minutes
- **NFR-P-02**: Prediction generation runs in < 30 seconds
- **NFR-P-03**: Memory usage < 2GB during execution

### 5.2 Usability (NFR-U)
- **NFR-U-01**: Single command execution (`python predict.py`)
- **NFR-U-02**: Clear error messages for missing dependencies
- **NFR-U-03**: Progress indicators during data download

### 5.3 Maintainability (NFR-M)
- **NFR-M-01**: Type hints on all functions (PEP 484)
- **NFR-M-02**: Docstrings follow Google/NumPy style
- **NFR-M-03**: Maximum function length: 50 lines
- **NFR-M-04**: Modular design with separate files for data, features, model, bias
- **NFR-M-05**: Unit test coverage > 70%

### 5.4 Compatibility (NFR-C)
- **NFR-C-01**: Python 3.9+ support
- **NFR-C-02**: Cross-platform (Linux, macOS, Windows)
- **NFR-C-03**: Minimal dependency footprint (FastF1, pandas, numpy, scikit-learn)

### 5.5 Documentation (NFR-D)
- **NFR-D-01**: README with installation, usage, examples
- **NFR-D-02**: Inline comments explaining complex logic
- **NFR-D-03**: Mathematical formulas documented in docstrings
- **NFR-D-04**: Architecture diagram (ASCII or Mermaid)
- **NFR-D-05**: Feature weight rationale explained

---

## 6. Data Requirements

### 6.1 FastF1 API Data
**Available Data Types**:
- Session results (Qualifying, Race)
- Lap times and sector times
- Telemetry (throttle, brake, speed - **NOT USED for simplicity**)
- Tyre compound data
- Weather data
- Driver and constructor standings
- Historical race results via Ergast API

**Data Structure**:
- All data returned as Pandas DataFrames
- Cached locally for performance
- Historical data available from 2018 onwards (full telemetry)
- Championship results available 1950-2024

### 6.2 Data Not Available in FastF1 (Supplementary Sources)
| Data Type | Source | Status |
|-----------|--------|--------|
| Driver age/experience | Manual dataset | **TO IMPLEMENT** |
| Team development trajectory | Derived from FastF1 | Calculated |
| Circuit characteristics | Manual dataset | **TO IMPLEMENT** |
| Regulation changes (2026) | Hardcoded assumptions | **TO IMPLEMENT** |

### 6.3 Data Processing Pipeline
```
Raw FastF1 Data (2021-2024)
    ↓
Data Cleaning (null handling, DNF coding)
    ↓
Feature Engineering (metrics calculation)
    ↓
Recency Weighting (2024: 40%, 2023: 30%, 2022: 20%, 2021: 10%)
    ↓
Bias Injection Layer
    ↓
Prediction Model
    ↓
Ranked Output (Top 10)
```

---

## 7. Technical Constraints

### 7.1 API Limitations
- FastF1 caching required to avoid repeated downloads
- Telemetry data not available for all historical races (pre-2018)
- API response time varies (3-30 seconds per session)

### 7.2 Model Limitations
- No mid-season driver transfers handling
- Assumes consistent 2025 calendar structure
- Cannot predict black swan events (crashes, mechanical failures)
- Limited to top 10 drivers (insufficient data for backmarkers)

### 7.3 Bias Constraints
- Manual bias percentages (not learned from data)
- Requires careful tuning to avoid unrealistic outcomes
- Storyline bias may conflict with statistical probabilities

---

## 8. Success Metrics

### 8.1 Model Accuracy (Post-Season Validation)
- **Metric 1**: Top 3 prediction accuracy (% correct)
- **Metric 2**: Average position error (Mean Absolute Error)
- **Metric 3**: Correct championship winner prediction (binary)

### 8.2 Code Quality
- **Metric 1**: All functions have type hints (100% compliance)
- **Metric 2**: Docstring coverage (100% for public functions)
- **Metric 3**: Pylint score > 8.5/10

### 8.3 Usability
- **Metric 1**: Time from clone to first prediction < 10 minutes
- **Metric 2**: Zero dependency conflicts on fresh install

---

## 9. Dependencies

### 9.1 Core Libraries
```
fastf1>=3.7.0       # F1 data API
pandas>=2.0.0       # Data manipulation
numpy>=1.24.0       # Numerical computing
scikit-learn>=1.3.0 # ML utilities (optional, for ensemble)
```

### 9.2 Development Tools
```
pytest>=7.0.0       # Testing
black>=23.0.0       # Code formatting
mypy>=1.0.0         # Type checking
```

---

## 10. Risk Assessment

| Risk | Likelihood | Impact | Mitigation |
|------|------------|--------|------------|
| FastF1 API changes break code | Medium | High | Version pinning, robust error handling |
| Bias overwhelms statistical signal | Medium | Medium | Bias validation tests, cap at ±20% |
| Insufficient 2025 data (new regs) | High | Medium | Conservative predictions, confidence intervals |
| Driver lineup changes mid-season | Low | High | Manual override mechanism |
| Model overfits to recent seasons | Medium | Medium | Cross-validation on 2020 data |

---

## 11. Timeline & Milestones

### Phase 1: Data Foundation (Week 1)
- FastF1 API integration
- Data extraction pipeline for 2021-2024
- Caching implementation

### Phase 2: Feature Engineering (Week 2)
- Core metrics calculation
- Recency weighting implementation
- Constructor strength indexing

### Phase 3: Model Development (Week 3)
- Weighted scoring algorithm
- Bias injection layer
- Prediction ranking system

### Phase 4: Validation & Documentation (Week 4)
- Backtesting on 2024 data
- Documentation completion
- Code cleanup and type hints

---

## 12. Open Questions

1. **Q**: Should we include sprint race results in predictions?  
   **Status**: TBD - Depends on data availability and weight assignment

2. **Q**: How to handle mid-season driver changes (e.g., Ricciardo replacement)?  
   **Status**: TBD - May require manual configuration file

3. **Q**: Should 2026 regulation changes affect 2025 predictions?  
   **Status**: NO - Out of scope for this version

4. **Q**: Include weather as a feature (wet vs dry race performance)?  
   **Status**: TBD - P2 priority if time permits

---

## 13. Glossary

- **WDC**: World Drivers' Championship
- **DNF**: Did Not Finish
- **FastF1**: Python library for F1 data access
- **Recency Weighting**: Giving more importance to recent performance data
- **Bias Injection**: Manual adjustment to favor specific drivers based on storyline
- **Feature Engineering**: Creating predictive variables from raw data
- **Constructor**: F1 team (e.g., McLaren, Red Bull)

---

## 14. Appendix A: Feature Weight Rationale

### Proposed Weights (Subject to Tuning)
```python
FEATURE_WEIGHTS = {
    'avg_finish_position': 0.25,      # Core performance
    'podium_rate': 0.20,               # Winning capability
    'points_per_race': 0.20,           # Consistency
    'constructor_strength': 0.15,      # Machinery quality
    'qualifying_avg': 0.10,            # Grid position
    'dnf_rate': -0.10,                 # Reliability (negative)
}

RECENCY_DECAY = {
    2024: 0.40,
    2023: 0.30,
    2022: 0.20,
    2021: 0.10
}

STORYLINE_BIAS = {
    'Lando Norris': 1.15,       # +15% boost
    'Oscar Piastri': 1.10,      # +10% boost
    'Max Verstappen': 1.12      # +12% boost
}
```

---

## 15. Appendix B: Expected Output Format

```json
{
  "prediction_date": "2026-02-04",
  "season": 2025,
  "model_version": "1.0",
  "predictions": [
    {
      "rank": 1,
      "driver": "Lando Norris",
      "team": "McLaren",
      "predicted_points": 412,
      "confidence": 0.78,
      "bias_applied": "+15%"
    },
    {
      "rank": 2,
      "driver": "Max Verstappen",
      "team": "Red Bull",
      "predicted_points": 398,
      "confidence": 0.82,
      "bias_applied": "+12%"
    },
    ...
  ],
  "feature_importance": {
    "avg_finish_position": 0.25,
    "podium_rate": 0.20,
    ...
  }
}
```

---

**Document Status**: ✅ Ready for Technical Implementation  
**Next Step**: Refer to Technical Implementation Plan