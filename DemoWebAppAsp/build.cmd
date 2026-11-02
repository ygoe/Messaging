@echo off

dotnet publish

dotnet publish -r linux-arm -p:PublishAot=false -p:PublishSingleFile=true -p:PublishTrimmed=true

echo.
echo.

bin\Release\net9.0\win-x64\publish\DemoWebAppAsp.exe

pause
