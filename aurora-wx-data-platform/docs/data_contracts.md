# Data Contracts

## Weather Event (Avro)

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| timestamp | long | yes | Event time, ms since epoch |
| source | string | yes | openweathermap, noaa, iot_sensor, mqtt |
| temp_c | double | yes | Temperature Celsius |
| humidity | int | yes | 0-100 |
| pressure_hpa | double | yes | hPa |
| wind_speed_ms | double | yes | m/s |
| conditions | string | yes | Clear, Clouds, Rain, etc. |
| trust_score | double | yes | 0-1 |
| lat, lon | double | no | Geo coordinates |
| city, station_id, sensor_id | string | no | Identifiers |

## API Response (JSON)

```json
{
  "temp_c": 22.5,
  "humidity": 65,
  "conditions": "Clear",
  "lat": 40.71,
  "lon": -74.01,
  "_location_masked": false
}
```
