#property service
#property strict
#property version   "1.00"
#property description "PurePythonMT5Copier async close executor. Runs as an MT5 Service on the slave terminal."

input int PollMilliseconds = 20;
input int MagicNumber = 260714;

string ROOT_DIR = "PurePythonMT5Copier\\async_close";
string REQUEST_DIR = "PurePythonMT5Copier\\async_close\\requests";
string ACK_DIR = "PurePythonMT5Copier\\async_close\\acks";

int OnStart()
{
   FolderCreate("PurePythonMT5Copier", FILE_COMMON);
   FolderCreate("PurePythonMT5Copier\\async_close", FILE_COMMON);
   FolderCreate(REQUEST_DIR, FILE_COMMON);
   FolderCreate(ACK_DIR, FILE_COMMON);

   Print("PurePythonMT5Copier async close service started.");
   while(!IsStopped())
   {
      ProcessRequestFiles();
      Sleep(MathMax(PollMilliseconds, 10));
   }
   Print("PurePythonMT5Copier async close service stopped.");
   return 0;
}

void ProcessRequestFiles()
{
   string file_name = "";
   long search = FileFindFirst(REQUEST_DIR + "\\*.csv", file_name, FILE_COMMON);
   if(search == INVALID_HANDLE)
      return;

   do
   {
      ProcessRequestFile(file_name);
   }
   while(FileFindNext(search, file_name));

   FileFindClose(search);
}

void ProcessRequestFile(const string file_name)
{
   string path = REQUEST_DIR + "\\" + file_name;
   int handle = FileOpen(path, FILE_READ | FILE_TXT | FILE_COMMON | FILE_ANSI);
   if(handle == INVALID_HANDLE)
      return;

   int sent = 0;
   int failed = 0;
   while(!FileIsEnding(handle))
   {
      string line = FileReadString(handle);
      StringTrimLeft(line);
      StringTrimRight(line);
      if(line == "")
         continue;

      string parts[];
      int count = StringSplit(line, ';', parts);
      if(count < 1)
         continue;

      ulong ticket = (ulong)StringToInteger(parts[0]);
      int deviation = 20;
      if(count >= 2)
         deviation = (int)StringToInteger(parts[1]);

      if(SendAsyncClose(ticket, deviation))
         sent++;
      else
         failed++;
   }
   FileClose(handle);

   FileDelete(path, FILE_COMMON);
   WriteAck(file_name, sent, failed);
}

bool SendAsyncClose(const ulong ticket, const int deviation)
{
   if(!PositionSelectByTicket(ticket))
      return true;

   string symbol = PositionGetString(POSITION_SYMBOL);
   double volume = PositionGetDouble(POSITION_VOLUME);
   long position_type = PositionGetInteger(POSITION_TYPE);

   MqlTick tick;
   if(!SymbolInfoTick(symbol, tick))
      return false;

   MqlTradeRequest request;
   MqlTradeResult result;
   ZeroMemory(request);
   ZeroMemory(result);

   request.action = TRADE_ACTION_DEAL;
   request.position = ticket;
   request.symbol = symbol;
   request.volume = volume;
   request.deviation = deviation;
   request.magic = MagicNumber;
   request.comment = "ASYNC_COPY_CLOSE";
   request.type_time = ORDER_TIME_GTC;
   request.type_filling = BestFillingMode(symbol);

   if(position_type == POSITION_TYPE_BUY)
   {
      request.type = ORDER_TYPE_SELL;
      request.price = tick.bid;
   }
   else
   {
      request.type = ORDER_TYPE_BUY;
      request.price = tick.ask;
   }

   return OrderSendAsync(request, result);
}

ENUM_ORDER_TYPE_FILLING BestFillingMode(const string symbol)
{
   long filling = 0;
   if(!SymbolInfoInteger(symbol, SYMBOL_FILLING_MODE, filling))
      return ORDER_FILLING_IOC;

   if((filling & SYMBOL_FILLING_IOC) == SYMBOL_FILLING_IOC)
      return ORDER_FILLING_IOC;
   if((filling & SYMBOL_FILLING_FOK) == SYMBOL_FILLING_FOK)
      return ORDER_FILLING_FOK;

   return ORDER_FILLING_RETURN;
}

void WriteAck(const string request_name, const int sent, const int failed)
{
   string ack_name = StringSubstr(request_name, 0, StringLen(request_name) - 4) + ".ack";
   int handle = FileOpen(ACK_DIR + "\\" + ack_name, FILE_WRITE | FILE_TXT | FILE_COMMON | FILE_ANSI);
   if(handle == INVALID_HANDLE)
      return;
   FileWrite(handle, "sent=" + IntegerToString(sent));
   FileWrite(handle, "failed=" + IntegerToString(failed));
   FileClose(handle);
}
