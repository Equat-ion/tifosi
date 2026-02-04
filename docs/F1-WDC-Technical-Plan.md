# Technical Implementation Plan
## F1 WDC Rank Predictor - FastF1 API Integration

**Version:** 1.0  
**Date:** February 4, 2026  
**Related Doc:** F1-WDC-Predictor-PRD.md

---

## 1. Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                     F1 WDC PREDICTOR SYSTEM                     │
└─────────────────────────────────────────────────────────────────┘

┌──────────────┐      ┌──────────────┐      ┌──────────────┐
│   FastF1     │──────▶│    Data      │──────▶│   Feature    │
│   API Layer  │      │  Collector   │      │  Engineer    │
└──────────────┘      └──────────────┘      └──────────────┘
                              │                      │
                              ▼                      ▼
                      ┌──────────────┐      ┌──────────────┐
                      │  Local Cache │      │   Recency    │
                      │   (Pickle)   │      │   Weighter   │
                      └──────────────┘      └──────────────┘
                                                    │
                                                    ▼
┌──────────────┐      ┌──────────────┐      ┌──────────────┐
│   Storyline  │──────▶│  Prediction  │──────▶│   Output     │
│   Bias Layer │      │    Engine    │      │  Formatter   │
└──────────────┘      └──────────────┘      └──────────────┘
                                                    │
                                                    ▼
                                            ┌──────────────┐
                                            │ JSON / CSV   │
                                            │   Console    │
                                            └──────────────┘
```

---

## 2. Project Structure

```
f1-wdc-predictor/
│
├── src/
│   ├── __init__.py
│   ├── data_collector.py        # FastF1 API wrapper
│   ├── feature_engineer.py      # Metric calculations
│   ├── recency_weighter.py      # Time decay functions
│   ├── bias_layer.py            # Storyline adjustments
│   ├── prediction_engine.py     # Core ranking algorithm
│   └── output_formatter.py      # Result presentation
│
├── data/
│   ├── cache/                   # FastF1 cached sessions
│   ├── processed/               # Intermediate datasets
│   └── supplementary/           # Manual data (driver ages, etc.)
│
├── config/
│   ├── weights.yaml             # Feature weights
│   ├── bias_config.yaml         # Storyline bias parameters
│   └── drivers_2025.yaml        # 2025 driver lineup
│
├── tests/
│   ├── test_data_collector.py
│   ├── test_features.py
│   └── test_prediction.py
│
├── outputs/
│   ├── predictions.json
│   └── predictions.csv
│
├── notebooks/
│   └── exploration.ipynb        # Data exploration
│
├── requirements.txt
├── README.md
├── predict.py                   # Main entry point
└── validate.py                  # Backtesting script
```

---

## 3. Module Specifications

### 3.1 Data Collector (`data_collector.py`)

**Purpose**: Interface with FastF1 API to extract historical F1 data

**Key Classes**:
```python
class FastF1Collector:
    """Handles all FastF1 API interactions with caching."""
    
    def __init__(self, cache_dir: str = "data/cache"):
        """Initialize with local cache directory."""
        
    def get_season_results(self, year: int) -> pd.DataFrame:
        """Extract all race results for a season."""
        
    def get_qualifying_results(self, year: int) -> pd.DataFrame:
        """Extract qualifying results for a season."""
        
    def get_driver_standings(self, year: int) -> pd.DataFrame:
        """Get final driver standings for a year."""
        
    def get_lap_times(self, year: int, driver: str) -> pd.DataFrame:
        """Get lap time statistics for a driver in a season."""
        
    def get_dnf_count(self, year: int, driver: str) -> int:
        """Count DNFs for a driver in a season."""
        
    def get_constructor_performance(self, year: int, team: str) -> dict:
        """Calculate team performance metrics."""
```

**FastF1 API Methods Used**:
```python
import fastf1

# Session loading
session = fastf1.get_session(year, event_name, session_type)
session.load()

# Race results
results = session.results  # DataFrame with finishing positions

# Lap data
laps = session.laps  # All lap times
driver_laps = laps.pick_driver('NOR')  # Filter by driver

# Qualifying
quali = fastf1.get_session(2024, 'Bahrain', 'Q')
quali.load()
quali_results = quali.results  # Grid positions

# Championship standings
# NOT DIRECTLY AVAILABLE - must be calculated from race results
```

**Data Extraction Logic**:
```python
def extract_historical_data(years: list[int]) -> dict[str, pd.DataFrame]:
    """
    Extract comprehensive data for specified years.
    
    Returns:
        {
            'race_results': DataFrame,
            'quali_results': DataFrame,
            'lap_times': DataFrame,
            'dnf_data': DataFrame,
            'constructor_data': DataFrame
        }
    """
    collector = FastF1Collector()
    data = {}
    
    # Enable caching (critical for performance)
    fastf1.Cache.enable_cache('data/cache')
    
    for year in years:
        # Get all events for the year
        schedule = fastf1.get_event_schedule(year)
        
        for event in schedule.itertuples():
            if event.EventFormat == 'conventional':  # Skip sprint weekends initially
                # Race data
                race = fastf1.get_session(year, event.EventName, 'R')
                race.load()
                # Process race.results
                
                # Qualifying data
                quali = fastf1.get_session(year, event.EventName, 'Q')
                quali.load()
                # Process quali.results
    
    return data
```

**Data Schema Output**:
```python
# race_results.csv
year, event, driver, team, grid, position, points, status, fastest_lap
2024, Bahrain, NOR, McLaren, 3, 2, 18, Finished, 1:32.445

# quali_results.csv
year, event, driver, team, q1_time, q2_time, q3_time, grid_position
2024, Bahrain, NOR, McLaren, 1:30.123, 1:29.876, 1:29.234, 3

# lap_times.csv
year, event, driver, lap_number, lap_time, compound, stint
2024, Bahrain, NOR, 15, 1:33.456, SOFT, 2

# dnf_data.csv
year, event, driver, reason
2024, Bahrain, SAR, Engine, Retired

# constructor_data.csv
year, team, total_points, avg_finish, podium_count, reliability_rate
2024, McLaren, 608, 3.8, 18, 0.94
```

---

### 3.2 Feature Engineer (`feature_engineer.py`)

**Purpose**: Transform raw data into predictive features with recency weighting

**Key Features to Engineer**:

```python
class FeatureEngineer:
    """Calculates performance metrics from raw F1 data."""
    
    def __init__(self, recency_weights: dict[int, float]):
        """
        Args:
            recency_weights: {2024: 0.40, 2023: 0.30, 2022: 0.20, 2021: 0.10}
        """
        self.recency_weights = recency_weights
    
    def calculate_driver_features(self, driver: str, years: list[int]) -> dict:
        """
        Calculate weighted features for a driver across multiple years.
        
        Features:
            1. avg_finish_position (lower is better)
            2. podium_rate (0-1)
            3. points_per_race
            4. dnf_rate (0-1, lower is better)
            5. avg_qualifying_position
            6. race_win_count
            7. fastest_lap_count
            8. overtake_ability (calculated)
            9. consistency_score (std dev of finishes)
            10. constructor_strength_index
        """
        features = {}
        
        for year in years:
            year_weight = self.recency_weights[year]
            
            # 1. Average Finish Position
            races = self.get_races_for_driver(driver, year)
            finished_races = races[races['status'] == 'Finished']
            avg_pos = finished_races['position'].mean()
            features['avg_finish_pos'] += avg_pos * year_weight
            
            # 2. Podium Rate
            podiums = len(finished_races[finished_races['position'] <= 3])
            podium_rate = podiums / len(races) if len(races) > 0 else 0
            features['podium_rate'] += podium_rate * year_weight
            
            # 3. Points Per Race
            total_points = races['points'].sum()
            ppr = total_points / len(races) if len(races) > 0 else 0
            features['points_per_race'] += ppr * year_weight
            
            # 4. DNF Rate
            dnfs = len(races[races['status'] != 'Finished'])
            dnf_rate = dnfs / len(races) if len(races) > 0 else 0
            features['dnf_rate'] += dnf_rate * year_weight
            
            # ... continue for all features
        
        return features
```

**Feature Calculation Details**:

#### F1: Average Finish Position (Weighted)
```python
def calculate_avg_finish_position(driver_data: pd.DataFrame, 
                                   recency_weights: dict) -> float:
    """
    Weighted average of finish positions across years.
    
    Formula:
        Σ(finish_position_year * weight_year) / Σ(weight_year)
    
    Example:
        2024: avg=3.2, weight=0.40 → 1.28
        2023: avg=5.1, weight=0.30 → 1.53
        2022: avg=7.8, weight=0.20 → 1.56
        2021: avg=9.2, weight=0.10 → 0.92
        Total: 5.29
    """
    weighted_sum = 0
    for year, weight in recency_weights.items():
        year_data = driver_data[driver_data['year'] == year]
        finished = year_data[year_data['status'] == 'Finished']
        if len(finished) > 0:
            weighted_sum += finished['position'].mean() * weight
    return weighted_sum
```

#### F2: Podium Rate
```python
def calculate_podium_rate(driver_data: pd.DataFrame,
                          recency_weights: dict) -> float:
    """
    Weighted percentage of podium finishes.
    
    Formula:
        Σ(podiums_year / races_year * weight_year)
    
    Interpretation:
        0.0 = Never podium
        1.0 = Always podium
    """
    weighted_rate = 0
    for year, weight in recency_weights.items():
        year_data = driver_data[driver_data['year'] == year]
        podiums = len(year_data[year_data['position'] <= 3])
        races = len(year_data)
        if races > 0:
            weighted_rate += (podiums / races) * weight
    return weighted_rate
```

#### F3: Constructor Strength Index
```python
def calculate_constructor_strength(team: str, year: int,
                                    all_teams_data: pd.DataFrame) -> float:
    """
    Relative team performance compared to field.
    
    Formula:
        team_avg_points_per_race / field_avg_points_per_race
    
    Example:
        McLaren 2024: 14.2 pts/race
        Field avg: 4.8 pts/race
        Strength Index: 14.2 / 4.8 = 2.96 (dominant)
        
        Haas 2024: 0.9 pts/race
        Strength Index: 0.9 / 4.8 = 0.19 (backmarker)
    """
    team_data = all_teams_data[
        (all_teams_data['team'] == team) & 
        (all_teams_data['year'] == year)
    ]
    team_ppr = team_data['points'].sum() / len(team_data['event'].unique())
    
    field_ppr = all_teams_data[all_teams_data['year'] == year]['points'].mean()
    
    return team_ppr / field_ppr if field_ppr > 0 else 1.0
```

#### F4: Consistency Score
```python
def calculate_consistency(driver_data: pd.DataFrame) -> float:
    """
    Inverse of standard deviation of finish positions.
    
    Formula:
        1 / (1 + std_dev(positions))
    
    Example:
        Verstappen: [1,1,1,2,1,1,3] → std=0.69 → score=0.59 (very consistent)
        Perez: [2,8,15,4,12,3,18] → std=5.94 → score=0.14 (inconsistent)
    """
    finished = driver_data[driver_data['status'] == 'Finished']
    if len(finished) < 3:
        return 0.5  # Insufficient data
    
    std_dev = finished['position'].std()
    return 1 / (1 + std_dev)
```

#### F5: Qualifying Performance
```python
def calculate_avg_qualifying_position(driver: str, year: int,
                                       quali_data: pd.DataFrame) -> float:
    """
    Average grid position across season.
    
    Lower is better (pole = 1).
    """
    driver_quali = quali_data[
        (quali_data['driver'] == driver) & 
        (quali_data['year'] == year)
    ]
    return driver_quali['grid_position'].mean()
```

---

### 3.3 Recency Weighter (`recency_weighter.py`)

**Purpose**: Apply time-decay to historical performance

```python
class RecencyWeighter:
    """Applies exponential decay to historical data."""
    
    # Default weights (can be overridden)
    DEFAULT_WEIGHTS = {
        2024: 0.40,  # Most recent, highest weight
        2023: 0.30,  # Last year
        2022: 0.20,  # Two years ago
        2021: 0.10   # Three years ago (oldest)
    }
    
    def __init__(self, weights: dict[int, float] = None):
        self.weights = weights or self.DEFAULT_WEIGHTS
        self._validate_weights()
    
    def _validate_weights(self):
        """Ensure weights sum to 1.0."""
        total = sum(self.weights.values())
        assert abs(total - 1.0) < 0.01, f"Weights must sum to 1.0, got {total}"
    
    def apply_decay(self, historical_data: dict[int, float]) -> float:
        """
        Apply weighted average to historical metric.
        
        Args:
            historical_data: {year: metric_value}
            
        Returns:
            Weighted metric value
            
        Example:
            Points per race: {2024: 12.5, 2023: 8.2, 2022: 4.1, 2021: 2.0}
            Weighted: 12.5*0.4 + 8.2*0.3 + 4.1*0.2 + 2.0*0.1 = 8.88
        """
        weighted_sum = 0.0
        for year, value in historical_data.items():
            if year in self.weights:
                weighted_sum += value * self.weights[year]
        return weighted_sum
    
    def adjust_for_car_development(self, team: str, 
                                     weights: dict[int, float]) -> dict[int, float]:
        """
        Adjust weights based on team trajectory.
        
        If team improved significantly in 2024 (e.g., McLaren):
            - Increase 2024 weight to 0.50
            - Decrease earlier years proportionally
            
        If team declined (e.g., Mercedes):
            - Decrease 2024 weight to 0.35
            - Increase earlier years
        """
        # Team improvement/decline factors (hardcoded for 2025 prediction)
        TEAM_TRAJECTORIES = {
            'McLaren': 1.25,      # Strong improvement → weight recent more
            'Red Bull': 0.85,     # Decline from dominance → weight past more
            'Ferrari': 0.95,      # Slight decline
            'Mercedes': 1.10,     # Recovery trajectory
            'Aston Martin': 0.75  # Significant decline
        }
        
        adjustment = TEAM_TRAJECTORIES.get(team, 1.0)
        adjusted_weights = weights.copy()
        
        # Apply adjustment to 2024, redistribute to other years
        adjusted_weights[2024] *= adjustment
        
        # Renormalize
        total = sum(adjusted_weights.values())
        for year in adjusted_weights:
            adjusted_weights[year] /= total
        
        return adjusted_weights
```

---

### 3.4 Bias Layer (`bias_layer.py`)

**Purpose**: Apply storyline-driven adjustments to predictions

```python
class StorylineBiasLayer:
    """Injects narrative-driven biases into predictions."""
    
    # Bias multipliers (1.0 = no bias, >1.0 = boost, <1.0 = penalize)
    BIAS_CONFIG = {
        'Lando Norris': {
            'multiplier': 1.15,
            'justification': 'McLaren fastest car 2024, title contender 2025',
            'affected_features': ['points_per_race', 'podium_rate', 'race_wins']
        },
        'Oscar Piastri': {
            'multiplier': 1.10,
            'justification': 'McLaren machinery, consistency focus',
            'affected_features': ['consistency_score', 'points_per_race']
        },
        'Max Verstappen': {
            'multiplier': 1.12,
            'justification': 'Historical dominance, clutch performer',
            'affected_features': ['race_wins', 'qualifying_avg', 'consistency']
        }
    }
    
    def __init__(self, bias_config: dict = None):
        self.bias_config = bias_config or self.BIAS_CONFIG
    
    def apply_bias(self, driver: str, features: dict[str, float]) -> dict[str, float]:
        """
        Apply bias multiplier to specified features.
        
        Args:
            driver: Driver name
            features: Dictionary of feature values
            
        Returns:
            Adjusted feature dictionary
        """
        if driver not in self.bias_config:
            return features  # No bias for this driver
        
        bias = self.bias_config[driver]
        multiplier = bias['multiplier']
        affected = bias['affected_features']
        
        adjusted_features = features.copy()
        for feature_name in affected:
            if feature_name in adjusted_features:
                # Apply multiplier
                original = adjusted_features[feature_name]
                adjusted_features[feature_name] = original * multiplier
                
                # Log the adjustment
                print(f"  [{driver}] {feature_name}: {original:.3f} → "
                      f"{adjusted_features[feature_name]:.3f} "
                      f"({multiplier}x bias)")
        
        return adjusted_features
    
    def validate_bias(self, predictions: list[dict]) -> bool:
        """
        Ensure bias doesn't create impossible scenarios.
        
        Constraints:
            - No driver can have >100% podium rate
            - Total predicted points must be reasonable
            - Top 3 must have plausible point gaps
        """
        # Check podium rate
        for pred in predictions:
            if pred.get('podium_rate', 0) > 1.0:
                print(f"WARNING: {pred['driver']} has impossible podium rate: "
                      f"{pred['podium_rate']}")
                return False
        
        # Check point distribution
        if len(predictions) >= 3:
            gap_1_2 = predictions[0]['points'] - predictions[1]['points']
            gap_2_3 = predictions[1]['points'] - predictions[2]['points']
            
            if gap_1_2 > 150 or gap_2_3 > 150:
                print(f"WARNING: Unrealistic point gaps")
                return False
        
        return True
```

---

### 3.5 Prediction Engine (`prediction_engine.py`)

**Purpose**: Core algorithm that combines features and produces rankings

```python
class WDCPredictionEngine:
    """Main prediction algorithm."""
    
    # Feature weights (sum to 1.0)
    FEATURE_WEIGHTS = {
        'avg_finish_position': 0.25,   # Core performance (negative correlation)
        'podium_rate': 0.20,            # Winning capability
        'points_per_race': 0.20,        # Consistency
        'constructor_strength': 0.15,   # Machinery quality
        'qualifying_avg': 0.10,         # Grid position (negative)
        'dnf_rate': -0.10,              # Reliability penalty
    }
    
    def __init__(self, features: pd.DataFrame, bias_layer: StorylineBiasLayer):
        self.features = features
        self.bias_layer = bias_layer
    
    def calculate_driver_score(self, driver: str, features: dict) -> float:
        """
        Calculate composite score for a driver.
        
        Formula:
            score = Σ(feature_i * weight_i) for positive features
                  - Σ(feature_i * |weight_i|) for negative features
        
        Normalization:
            - avg_finish_position: inverted (1/position)
            - qualifying_avg: inverted (1/position)
            - Other metrics: used directly (already 0-1 or normalized)
        """
        score = 0.0
        
        # Positive contributions
        score += (1 / features['avg_finish_position']) * self.FEATURE_WEIGHTS['avg_finish_position']
        score += features['podium_rate'] * self.FEATURE_WEIGHTS['podium_rate']
        score += features['points_per_race'] / 25.0 * self.FEATURE_WEIGHTS['points_per_race']  # Normalize by max points
        score += features['constructor_strength'] * self.FEATURE_WEIGHTS['constructor_strength']
        score += (1 / features['qualifying_avg']) * self.FEATURE_WEIGHTS['qualifying_avg']
        
        # Negative contribution
        score -= features['dnf_rate'] * abs(self.FEATURE_WEIGHTS['dnf_rate'])
        
        return score
    
    def predict_championship(self, top_n: int = 10) -> list[dict]:
        """
        Predict final WDC standings.
        
        Steps:
            1. Calculate base scores for all drivers
            2. Apply storyline bias
            3. Rank drivers by adjusted score
            4. Convert scores to predicted points
            5. Return top N drivers
        """
        predictions = []
        
        for driver in self.features['driver'].unique():
            driver_features = self.features[self.features['driver'] == driver].iloc[0].to_dict()
            
            # Base score
            base_score = self.calculate_driver_score(driver, driver_features)
            
            # Apply bias
            biased_features = self.bias_layer.apply_bias(driver, driver_features)
            biased_score = self.calculate_driver_score(driver, biased_features)
            
            predictions.append({
                'driver': driver,
                'team': driver_features['team'],
                'base_score': base_score,
                'biased_score': biased_score,
                'bias_applied': f"{((biased_score/base_score - 1)*100):.1f}%" if base_score > 0 else "0%"
            })
        
        # Sort by biased score (descending)
        predictions.sort(key=lambda x: x['biased_score'], reverse=True)
        
        # Convert scores to predicted points
        predictions = self._scores_to_points(predictions, top_n)
        
        # Validate
        if not self.bias_layer.validate_bias(predictions):
            print("WARNING: Bias validation failed, results may be unrealistic")
        
        return predictions[:top_n]
    
    def _scores_to_points(self, predictions: list[dict], top_n: int) -> list[dict]:
        """
        Convert normalized scores to championship points.
        
        Approach:
            - Winner gets ~450 points (realistic for 24-race season)
            - Points decay exponentially for lower positions
            - Use actual 2024 point distribution as reference
        """
        # Reference: 2024 championship point distribution pattern
        # P1: 450, P2: 380, P3: 320, P4: 280, P5: 220, P6: 180, P7: 140, P8: 100, P9: 60, P10: 30
        
        REFERENCE_POINTS = [450, 380, 320, 280, 220, 180, 140, 100, 60, 30]
        
        for i, pred in enumerate(predictions[:top_n]):
            pred['rank'] = i + 1
            pred['predicted_points'] = REFERENCE_POINTS[i] if i < len(REFERENCE_POINTS) else 10
            
            # Add confidence (inverse of score variance)
            pred['confidence'] = self._calculate_confidence(pred)
        
        return predictions
    
    def _calculate_confidence(self, prediction: dict) -> float:
        """
        Estimate prediction confidence.
        
        Higher confidence for:
            - Consistent historical performance (low variance)
            - Strong constructor (more predictable)
            - Experienced drivers
        """
        # Simplified confidence (0-1)
        # In production, would use statistical methods
        base_confidence = 0.75
        
        # Adjust based on bias magnitude
        bias_pct = float(prediction['bias_applied'].rstrip('%'))
        confidence_penalty = abs(bias_pct) / 100 * 0.1  # Max 10% penalty for bias
        
        return max(0.5, min(0.95, base_confidence - confidence_penalty))
```

---

### 3.6 Output Formatter (`output_formatter.py`)

```python
class OutputFormatter:
    """Formats predictions for different output types."""
    
    def to_json(self, predictions: list[dict], filepath: str = "outputs/predictions.json"):
        """Export to JSON format."""
        output = {
            "prediction_date": datetime.now().isoformat(),
            "season": 2025,
            "model_version": "1.0",
            "predictions": predictions,
            "feature_weights": WDCPredictionEngine.FEATURE_WEIGHTS,
            "recency_weights": RecencyWeighter.DEFAULT_WEIGHTS,
            "bias_config": StorylineBiasLayer.BIAS_CONFIG
        }
        
        with open(filepath, 'w') as f:
            json.dump(output, f, indent=2)
        
        print(f"✅ JSON output saved to {filepath}")
    
    def to_csv(self, predictions: list[dict], filepath: str = "outputs/predictions.csv"):
        """Export to CSV format."""
        df = pd.DataFrame(predictions)
        df.to_csv(filepath, index=False)
        print(f"✅ CSV output saved to {filepath}")
    
    def to_console(self, predictions: list[dict]):
        """Print human-readable summary."""
        print("\n" + "="*70)
        print("  🏎️  F1 2025 WORLD DRIVERS' CHAMPIONSHIP PREDICTION")
        print("="*70)
        print()
        
        print(f"{'Rank':<6}{'Driver':<20}{'Team':<15}{'Points':<10}{'Bias':<10}{'Confidence':<10}")
        print("-"*70)
        
        for pred in predictions:
            print(f"{pred['rank']:<6}"
                  f"{pred['driver']:<20}"
                  f"{pred['team']:<15}"
                  f"{pred['predicted_points']:<10}"
                  f"{pred['bias_applied']:<10}"
                  f"{pred['confidence']:.2f}")
        
        print("\n" + "="*70)
        
        # Feature importance
        print("\n📊 FEATURE IMPORTANCE:")
        for feature, weight in WDCPredictionEngine.FEATURE_WEIGHTS.items():
            print(f"  {feature:<30} {weight:>6.1%}")
```

---

## 4. Data Not Available in FastF1 - Workarounds

### 4.1 Driver Age/Experience
**Issue**: FastF1 doesn't provide driver biographical data  
**Solution**: Create manual CSV

```csv
# data/supplementary/driver_info.csv
driver,birth_year,f1_debut_year,team_2025
Max Verstappen,1997,2015,Red Bull
Lando Norris,1999,2019,McLaren
Oscar Piastri,2001,2023,McLaren
...
```

### 4.2 2025 Driver Lineup
**Issue**: Future season lineups not in API  
**Solution**: Config file

```yaml
# config/drivers_2025.yaml
drivers:
  - name: Lando Norris
    team: McLaren
    number: 4
  - name: Oscar Piastri
    team: McLaren
    number: 81
  - name: Max Verstappen
    team: Red Bull
    number: 1
  # ... continue for top 10
```

### 4.3 Circuit Characteristics
**Issue**: No circuit difficulty/type metadata  
**Solution**: Derive from historical data or hardcode

```python
# Can be inferred from lap time variance
CIRCUIT_TYPES = {
    'Monaco': 'street',
    'Singapore': 'street',
    'Spa': 'high_speed',
    'Monza': 'high_speed',
    # ...
}
```

---

## 5. Algorithm Flow

```python
def main():
    """Main execution pipeline."""
    
    # 1. Initialize
    print("🏁 F1 WDC Predictor - Initializing...")
    fastf1.Cache.enable_cache('data/cache')
    
    # 2. Collect Data
    print("\n📡 Collecting historical data (2021-2024)...")
    collector = FastF1Collector()
    historical_data = collector.extract_all_data(years=[2021, 2022, 2023, 2024])
    
    # 3. Engineer Features
    print("\n🔧 Engineering features...")
    recency_weights = RecencyWeighter.DEFAULT_WEIGHTS
    engineer = FeatureEngineer(recency_weights)
    
    # Load 2025 driver lineup
    with open('config/drivers_2025.yaml') as f:
        drivers_2025 = yaml.safe_load(f)['drivers']
    
    features_list = []
    for driver_info in drivers_2025:
        driver = driver_info['name']
        print(f"  Processing {driver}...")
        
        features = engineer.calculate_driver_features(
            driver=driver,
            years=[2021, 2022, 2023, 2024],
            historical_data=historical_data
        )
        features['driver'] = driver
        features['team'] = driver_info['team']
        features_list.append(features)
    
    features_df = pd.DataFrame(features_list)
    
    # 4. Apply Bias
    print("\n🎯 Applying storyline bias...")
    bias_layer = StorylineBiasLayer()
    
    # 5. Predict
    print("\n🔮 Generating predictions...")
    engine = WDCPredictionEngine(features_df, bias_layer)
    predictions = engine.predict_championship(top_n=10)
    
    # 6. Output
    print("\n💾 Saving outputs...")
    formatter = OutputFormatter()
    formatter.to_json(predictions)
    formatter.to_csv(predictions)
    formatter.to_console(predictions)
    
    print("\n✅ Prediction complete!")

if __name__ == "__main__":
    main()
```

---

## 6. Validation Strategy

### Backtesting on 2024
```python
def validate_model():
    """Test model accuracy on 2024 season (treat as 'future')."""
    
    # Train on 2021-2023, predict 2024
    collector = FastF1Collector()
    train_data = collector.extract_all_data(years=[2021, 2022, 2023])
    
    # ... run prediction pipeline ...
    
    # Compare with actual 2024 results
    actual_2024 = fastf1.get_season(2024).get_driver_standings()
    
    # Calculate metrics
    mae = mean_absolute_error(actual_positions, predicted_positions)
    top3_accuracy = (predicted_top3 == actual_top3).sum() / 3
    
    print(f"Mean Absolute Error: {mae:.2f} positions")
    print(f"Top 3 Accuracy: {top3_accuracy:.1%}")
```

---

## 7. Configuration Files

### `config/weights.yaml`
```yaml
feature_weights:
  avg_finish_position: 0.25
  podium_rate: 0.20
  points_per_race: 0.20
  constructor_strength: 0.15
  qualifying_avg: 0.10
  dnf_rate: -0.10

recency_weights:
  2024: 0.40
  2023: 0.30
  2022: 0.20
  2021: 0.10
```

### `config/bias_config.yaml`
```yaml
storyline_bias:
  Lando Norris:
    multiplier: 1.15
    justification: "McLaren fastest car 2024, title contender"
    affected_features:
      - points_per_race
      - podium_rate
      - race_wins
  
  Oscar Piastri:
    multiplier: 1.10
    justification: "McLaren machinery, consistency"
    affected_features:
      - consistency_score
      - points_per_race
  
  Max Verstappen:
    multiplier: 1.12
    justification: "Historical dominance, clutch performer"
    affected_features:
      - race_wins
      - qualifying_avg
      - consistency_score
```

---

## 8. Dependencies & Installation

### `requirements.txt`
```
fastf1>=3.7.0
pandas>=2.0.0
numpy>=1.24.0
pyyaml>=6.0
pytest>=7.0.0
```

### Installation Steps
```bash
# Clone repository
git clone https://github.com/yourusername/f1-wdc-predictor.git
cd f1-wdc-predictor

# Create virtual environment
python3.9 -m venv venv
source venv/bin/activate  # On Linux/Mac
# venv\Scripts\activate   # On Windows

# Install dependencies
pip install -r requirements.txt

# Run prediction
python predict.py
```

---

## 9. Expected Output

### Console Output
```
🏁 F1 WDC Predictor - Initializing...

📡 Collecting historical data (2021-2024)...
  ✓ 2021: 22 races loaded
  ✓ 2022: 22 races loaded
  ✓ 2023: 22 races loaded
  ✓ 2024: 24 races loaded

🔧 Engineering features...
  Processing Lando Norris...
  Processing Oscar Piastri...
  Processing Max Verstappen...
  ... (10 drivers total)

🎯 Applying storyline bias...
  [Lando Norris] points_per_race: 12.450 → 14.318 (1.15x bias)
  [Lando Norris] podium_rate: 0.625 → 0.719 (1.15x bias)
  [Oscar Piastri] consistency_score: 0.712 → 0.783 (1.10x bias)
  [Max Verstappen] race_wins: 8.2 → 9.184 (1.12x bias)

🔮 Generating predictions...

💾 Saving outputs...
✅ JSON output saved to outputs/predictions.json
✅ CSV output saved to outputs/predictions.csv

======================================================================
  🏎️  F1 2025 WORLD DRIVERS' CHAMPIONSHIP PREDICTION
======================================================================

Rank  Driver              Team           Points    Bias      Confidence
----------------------------------------------------------------------
1     Lando Norris        McLaren        450       +15.0%    0.78      
2     Max Verstappen      Red Bull       380       +12.0%    0.82      
3     Oscar Piastri       McLaren        320       +10.0%    0.75      
4     Charles Leclerc     Ferrari        280       +0.0%     0.80      
5     George Russell      Mercedes       220       +0.0%     0.72      
6     Carlos Sainz        Williams       180       +0.0%     0.68      
7     Lewis Hamilton      Ferrari        140       +0.0%     0.74      
8     Fernando Alonso     Aston Martin   100       +0.0%     0.65      
9     Sergio Perez        Red Bull       60        +0.0%     0.58      
10    Pierre Gasly        Alpine         30        +0.0%     0.55      

======================================================================

📊 FEATURE IMPORTANCE:
  avg_finish_position            25.0%
  podium_rate                    20.0%
  points_per_race                20.0%
  constructor_strength           15.0%
  qualifying_avg                 10.0%
  dnf_rate                      -10.0%

✅ Prediction complete!
```

---

## 10. Advanced Considerations

### 10.1 Handling Edge Cases
```python
# Driver mid-season transfers
if driver_changed_teams_in_2024:
    # Weight 2024 performance by races with each team
    features = weighted_average_by_team(driver, 2024)

# Rookies with no historical data
if driver_is_rookie:
    # Use teammate as baseline with penalty factor
    features = estimate_from_junior_series(driver)
```

### 10.2 Sprint Weekend Handling
```python
# Sprint races award fewer points, weight differently
if race_format == 'sprint':
    points_weight = 0.5  # Half weight compared to conventional
```

### 10.3 Weather Adjustments (Optional)
```python
# If implementing weather factor
def calculate_wet_weather_skill(driver, historical_data):
    """Measure driver performance in wet races."""
    wet_races = historical_data[historical_data['weather'] == 'wet']
    return wet_races.groupby('driver')['position'].mean()
```

---

## 11. Testing Strategy

### Unit Tests
```python
# tests/test_features.py
def test_avg_finish_position():
    """Verify calculation correctness."""
    mock_data = pd.DataFrame({
        'driver': ['NOR'] * 5,
        'year': [2024] * 5,
        'position': [1, 2, 3, 4, 5],
        'status': ['Finished'] * 5
    })
    
    engineer = FeatureEngineer({2024: 1.0})
    result = engineer.calculate_avg_finish_position(mock_data)
    
    assert result == 3.0  # (1+2+3+4+5)/5

# tests/test_bias.py
def test_bias_validation():
    """Ensure bias doesn't create impossible scenarios."""
    bias_layer = StorylineBiasLayer()
    
    invalid_predictions = [
        {'driver': 'NOR', 'podium_rate': 1.5, 'points': 600}  # >100% podium rate
    ]
    
    assert not bias_layer.validate_bias(invalid_predictions)
```

---

## 12. Performance Optimization

### Caching Strategy
```python
# Enable FastF1 caching (mandatory)
fastf1.Cache.enable_cache('data/cache')

# Cache processed features
@lru_cache(maxsize=128)
def get_driver_features_cached(driver: str, year: int):
    return calculate_driver_features(driver, year)
```

### Parallel Processing
```python
from concurrent.futures import ThreadPoolExecutor

def process_drivers_parallel(drivers: list[str], years: list[int]):
    """Process multiple drivers concurrently."""
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [
            executor.submit(calculate_driver_features, driver, years)
            for driver in drivers
        ]
        results = [f.result() for f in futures]
    return results
```

---

## 13. Troubleshooting Common Issues

| Issue | Cause | Solution |
|-------|-------|----------|
| `SessionNotAvailableError` | Race data not yet available | Use `try/except` and skip missing races |
| Slow first run | API downloads all data | Normal - caching will speed up subsequent runs |
| Memory error | Loading too many years | Process years sequentially, not all at once |
| Missing driver data | Driver not in that season | Check driver name spelling, verify season |

---

## 14. Future Enhancements (Out of Scope for v1.0)

1. **Machine Learning Model**: Replace weighted scoring with RandomForest/XGBoost
2. **Race-by-Race Updates**: Real-time prediction adjustments
3. **Web Dashboard**: Interactive visualization with Plotly Dash
4. **Monte Carlo Simulation**: Probabilistic outcomes
5. **What-If Scenarios**: "What if Norris wins next 3 races?"

---

## 15. Mathematical Foundations

### Overall Score Formula
```
score = Σ(feature_i * weight_i)

Where:
- feature_i is normalized to [0, 1] or inverted for position-based metrics
- weight_i ∈ FEATURE_WEIGHTS (sum to 1.0)
- Bias multiplier applied: biased_score = score * storyline_multiplier
```

### Point Prediction Formula
```
predicted_points_i = REFERENCE_POINTS[rank_i]

Where rank is determined by:
rank_i = argsort(biased_scores, descending=True)[i]
```

### Confidence Calculation
```
confidence = base_confidence - (|bias_percent| / 100) * 0.1

Bounded: confidence ∈ [0.5, 0.95]
```

---

## 16. Code Style Guide

- **Type hints**: Mandatory for all function signatures
- **Docstrings**: Google style for all public functions
- **Line length**: Max 88 characters (Black formatter)
- **Naming**: `snake_case` for functions/variables, `PascalCase` for classes
- **Constants**: `UPPER_SNAKE_CASE` at module level

---

**Document Status**: ✅ Ready for Implementation  
**Estimated LOC**: ~1,200 lines  
**Estimated Development Time**: 4 weeks  

**Next Steps**:
1. Set up project structure
2. Implement `data_collector.py` with FastF1 integration
3. Build feature engineering pipeline
4. Test on 2024 data (backtesting)
5. Finalize bias parameters
6. Generate 2025 predictions