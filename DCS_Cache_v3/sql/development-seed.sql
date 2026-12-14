-- Development-only source fixtures. Never run as a production migration.
IF NOT EXISTS(SELECT 1 FROM dcs.WealthClients) INSERT dcs.WealthClients VALUES(10000000001),(10000000002),(10000000003),(9223372036854775807);
IF NOT EXISTS(SELECT 1 FROM dcs.GeoLocations) INSERT dcs.GeoLocations VALUES(-26.2041,28.0473,1),(-33.9249,18.4241,1),(-29.8587,31.0218,0);
IF NOT EXISTS(SELECT 1 FROM dcs.PaymentFrequency) INSERT dcs.PaymentFrequency VALUES(10000000001,1,100,0,12,'00112233-4455-6677-8899-aabbccddeeff'),(10000000002,2,200,7,3,'ffeeddcc-bbaa-9988-7766-554433221100');
GO
