@echo off

::bin\Release\net9.0\win-x64\publish\DemoApp.exe url=ws://ubuntu-1:8000/rmp count=500
bin\Release\net9.0\win-x64\publish\DemoApp.exe host=localhost port=8000 count=500

pause
