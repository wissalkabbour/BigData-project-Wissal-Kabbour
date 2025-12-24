USE ecom;

SELECT COUNT(*) AS total_events FROM events;

SELECT eventType, COUNT(*) AS c
FROM events
GROUP BY eventType
ORDER BY c DESC;

SELECT productId, COUNT(*) AS c
FROM events
GROUP BY productId
ORDER BY c DESC
LIMIT 10;
