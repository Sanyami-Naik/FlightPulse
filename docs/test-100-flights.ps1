# Runs a fresh 100-event synthetic batch; adjust prefix for a new run.
$statuses = @('ON_TIME','DELAYED','LANDED','CANCELLED')
$airports = @('JFK','ATL','ORD','LAX')
$prefix = 'METRIC'
$flights = 1..100 | ForEach-Object {
  $status = $statuses[($_ - 1) % $statuses.Count]
  @{
    flightId = "$prefix$($_.ToString('000'))"
    airport = $airports[($_ - 1) % $airports.Count]
    status = $status
    delayMinutes = if ($status -eq 'DELAYED') {45} else {0}
  }
}
$body = ConvertTo-Json -InputObject @($flights) -Depth 5
Invoke-RestMethod -Uri 'http://localhost:8080/api/flights/batch' -Method Post -ContentType 'application/json' -Body $body
