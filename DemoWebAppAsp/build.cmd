@echo off

pushd "%~dp0"

dotnet publish || goto error

dotnet publish -r linux-arm -p:PublishAot=false -p:PublishSingleFile=true -p:PublishTrimmed=true || goto error

echo.
echo.

..\artifacts\publish\DemoWebAppAsp\release\DemoWebAppAsp.exe

:error
popd
pause
