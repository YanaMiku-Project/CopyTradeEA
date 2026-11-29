#property copyright "YanaMiku Digital Solutions"
#property link      "https://github.com/YanaMiku-BOTz"
#property version   "1.00"

input int  InpSyncIntervalMs      = 100;
input int  InpHeartbeatIntervalMs = 500;
input long InpSourceMagicFilter   = 0;
input bool InpLogEnabled          = true;

#define COPIER_FOLDER   "YanaMikuCopier"
#define FILE_SNAPSHOT   "YanaMikuCopier\\snapshot.dat"
#define FILE_EVENTS     "YanaMikuCopier\\events.dat"
#define FILE_STATUS     "YanaMikuCopier\\status.dat"
#define FILE_ACK        "YanaMikuCopier\\ack.dat"
#define FILE_SRC_STATE  "YanaMikuCopier\\source_state.dat"
#define PROTO_VERSION   "V1"

struct SPositionInfo
{
   long     posId;
   ulong    ticket;
   string   symbol;
   int      type;
   double   volume;
   double   openPrice;
   double   sl;
   double   tp;
   long     magic;
   datetime openTime;
   string   comment;
};

struct SOrderInfo
{
   ulong    ticket;
   string   symbol;
   int      type;
   double   volume;
   double   priceOpen;
   double   priceStopLimit;
   double   sl;
   double   tp;
   int      typeTime;
   datetime expiration;
   long     magic;
   datetime setupTime;
   string   comment;
};

struct SEventRecord
{
   long     eventId;
   string   eventType;
   long     sourceId;
   string   symbol;
   int      tradeType;
   double   volume;
   double   auxVolume;
   double   price;
   double   stopLimit;
   double   sl;
   double   tp;
   int      typeTime;
   datetime expiration;
   long     magic;
   datetime eventTime;
   string   comment;
};

SPositionInfo g_prevPos[];
SOrderInfo    g_prevOrd[];
SEventRecord  g_eventQueue[];

long     g_seqId           = 0;
long     g_lastEventId     = 0;
long     g_lastAckEventId  = 0;
datetime g_lastSnapshotTs  = 0;
datetime g_lastHeartbeatTs = 0;
string   g_commStatus      = "INITIALIZING";
bool     g_isSyncing       = false;

void LogMsg(const string msg)
{
   if(InpLogEnabled)
      Print("[YanaMiku-Source] ", msg);
}

string SanitizeField(string text)
{
   StringReplace(text, "|", "_");
   StringReplace(text, "\r", "");
   StringReplace(text, "\n", "");
   return text;
}

uint ComputeChecksum(const string &lines[], int count)
{
   uint hash = 5381;
   for(int i = 0; i < count; i++)
   {
      int len = StringLen(lines[i]);
      for(int j = 0; j < len; j++)
      {
         ushort ch = StringGetCharacter(lines[i], j);
         hash = ((hash << 5) + hash) + (uint)ch;
      }
   }
   return hash;
}

bool EnsureCopierFolder()
{
   if(FileIsExist(COPIER_FOLDER, FILE_COMMON))
      return true;
   return FolderCreate(COPIER_FOLDER, FILE_COMMON);
}

bool AtomicWriteLines(const string targetFile, const string &payloadLines[], int payloadCount, const string headerTag)
{
   if(!EnsureCopierFolder())
      return false;

   string tmpFile = targetFile + ".tmp";
   int handle = INVALID_HANDLE;

   for(int attempt = 0; attempt < 10; attempt++)
   {
      handle = FileOpen(tmpFile, FILE_WRITE | FILE_TXT | FILE_ANSI | FILE_COMMON);
      if(handle != INVALID_HANDLE)
         break;
      Sleep(5);
   }

   if(handle == INVALID_HANDLE)
      return false;

   uint checksum = ComputeChecksum(payloadLines, payloadCount);
   string header = StringFormat("HEADER|%s|%s|%d|%u", PROTO_VERSION, headerTag, payloadCount, checksum);
   string footer = StringFormat("FOOTER|%s|%d|%u", PROTO_VERSION, payloadCount, checksum);

   FileWriteString(handle, header + "\r\n");
   for(int i = 0; i < payloadCount; i++)
      FileWriteString(handle, payloadLines[i] + "\r\n");
   FileWriteString(handle, footer + "\r\n");

   FileFlush(handle);
   FileClose(handle);

   bool moved = false;
   for(int attempt = 0; attempt < 20; attempt++)
   {
      if(FileMove(tmpFile, FILE_COMMON, targetFile, FILE_COMMON | FILE_REWRITE))
      {
         moved = true;
         break;
      }
      Sleep(5);
   }

   if(!moved)
   {
      FileDelete(tmpFile, FILE_COMMON);
      return false;
   }

   return true;
}

bool ReadValidatedLines(const string targetFile, string &payloadLines[], int &payloadCount)
{
   payloadCount = 0;
   ArrayResize(payloadLines, 0);

   if(!FileIsExist(targetFile, FILE_COMMON))
      return false;

   int handle = INVALID_HANDLE;
   for(int attempt = 0; attempt < 10; attempt++)
   {
      handle = FileOpen(targetFile, FILE_READ | FILE_TXT | FILE_ANSI | FILE_COMMON | FILE_SHARE_READ);
      if(handle != INVALID_HANDLE)
         break;
      Sleep(5);
   }

   if(handle == INVALID_HANDLE)
      return false;

   if(FileSize(handle) == 0)
   {
      FileClose(handle);
      return false;
   }

   string rawLines[];
   int rawCount = 0;

   while(!FileIsEnding(handle))
   {
      string line = FileReadString(handle);
      StringTrimRight(line);
      if(StringLen(line) == 0)
         continue;
      ArrayResize(rawLines, rawCount + 1);
      rawLines[rawCount] = line;
      rawCount++;
   }
   FileClose(handle);

   if(rawCount < 2)
      return false;

   string hCols[];
   int hCount = StringSplit(rawLines[0], '|', hCols);
   if(hCount < 5 || hCols[0] != "HEADER" || hCols[1] != PROTO_VERSION)
      return false;

   int expectedCount = (int)StringToInteger(hCols[3]);
   uint expectedHash = (uint)StringToInteger(hCols[4]);

   string fCols[];
   int fCount = StringSplit(rawLines[rawCount - 1], '|', fCols);
   if(fCount < 4 || fCols[0] != "FOOTER" || fCols[1] != PROTO_VERSION)
      return false;

   int footerCount = (int)StringToInteger(fCols[2]);
   uint footerHash = (uint)StringToInteger(fCols[3]);

   if(expectedCount != footerCount || expectedHash != footerHash)
      return false;

   if(rawCount - 2 != expectedCount)
      return false;

   ArrayResize(payloadLines, expectedCount);
   for(int i = 0; i < expectedCount; i++)
      payloadLines[i] = rawLines[i + 1];

   uint actualHash = ComputeChecksum(payloadLines, expectedCount);
   if(actualHash != expectedHash)
   {
      ArrayResize(payloadLines, 0);
      return false;
   }

   payloadCount = expectedCount;
   return true;
}

bool PassMagicFilter(long magic)
{
   if(InpSourceMagicFilter == 0)
      return true;
   return (magic == InpSourceMagicFilter);
}

int FindPosIndex(const SPositionInfo &arr[], long posId)
{
   int total = ArraySize(arr);
   for(int i = 0; i < total; i++)
   {
      if(arr[i].posId == posId)
         return i;
   }
   return -1;
}

int FindOrdIndex(const SOrderInfo &arr[], ulong ticket)
{
   int total = ArraySize(arr);
   for(int i = 0; i < total; i++)
   {
      if(arr[i].ticket == ticket)
         return i;
   }
   return -1;
}

void CollectLivePositions(SPositionInfo &outPos[])
{
   ArrayResize(outPos, 0);
   int total = PositionsTotal();
   int count = 0;

   for(int i = 0; i < total; i++)
   {
      ulong ticket = PositionGetTicket(i);
      if(ticket == 0)
         continue;
      if(!PositionSelectByTicket(ticket))
         continue;

      long magic = PositionGetInteger(POSITION_MAGIC);
      if(!PassMagicFilter(magic))
         continue;

      ArrayResize(outPos, count + 1);
      outPos[count].posId     = PositionGetInteger(POSITION_IDENTIFIER);
      outPos[count].ticket    = ticket;
      outPos[count].symbol    = PositionGetString(POSITION_SYMBOL);
      outPos[count].type      = (int)PositionGetInteger(POSITION_TYPE);
      outPos[count].volume    = PositionGetDouble(POSITION_VOLUME);
      outPos[count].openPrice = PositionGetDouble(POSITION_PRICE_OPEN);
      outPos[count].sl        = PositionGetDouble(POSITION_SL);
      outPos[count].tp        = PositionGetDouble(POSITION_TP);
      outPos[count].magic     = magic;
      outPos[count].openTime  = (datetime)PositionGetInteger(POSITION_TIME);
      outPos[count].comment   = SanitizeField(PositionGetString(POSITION_COMMENT));
      count++;
   }
}

void CollectLiveOrders(SOrderInfo &outOrd[])
{
   ArrayResize(outOrd, 0);
   int total = OrdersTotal();
   int count = 0;

   for(int i = 0; i < total; i++)
   {
      ulong ticket = OrderGetTicket(i);
      if(ticket == 0)
         continue;
      if(!OrderSelect(ticket))
         continue;

      long magic = OrderGetInteger(ORDER_MAGIC);
      if(!PassMagicFilter(magic))
         continue;

      ArrayResize(outOrd, count + 1);
      outOrd[count].ticket         = ticket;
      outOrd[count].symbol         = OrderGetString(ORDER_SYMBOL);
      outOrd[count].type           = (int)OrderGetInteger(ORDER_TYPE);
      outOrd[count].volume         = OrderGetDouble(ORDER_VOLUME_CURRENT);
      outOrd[count].priceOpen      = OrderGetDouble(ORDER_PRICE_OPEN);
      outOrd[count].priceStopLimit = OrderGetDouble(ORDER_PRICE_STOPLIMIT);
      outOrd[count].sl             = OrderGetDouble(ORDER_SL);
      outOrd[count].tp             = OrderGetDouble(ORDER_TP);
      outOrd[count].typeTime       = (int)OrderGetInteger(ORDER_TYPE_TIME);
      outOrd[count].expiration     = (datetime)OrderGetInteger(ORDER_TIME_EXPIRATION);
      outOrd[count].magic          = magic;
      outOrd[count].setupTime      = (datetime)OrderGetInteger(ORDER_TIME_SETUP);
      outOrd[count].comment        = SanitizeField(OrderGetString(ORDER_COMMENT));
      count++;
   }
}

void EnqueueEvent(const string evType, long sourceId, const string symbol, int tradeType,
                  double vol, double auxVol, double price, double stopLimit,
                  double sl, double tp, int typeTime, datetime expiration,
                  long magic, const string comment)
{
   g_lastEventId++;
   int idx = ArraySize(g_eventQueue);
   ArrayResize(g_eventQueue, idx + 1);

   g_eventQueue[idx].eventId    = g_lastEventId;
   g_eventQueue[idx].eventType  = evType;
   g_eventQueue[idx].sourceId   = sourceId;
   g_eventQueue[idx].symbol     = symbol;
   g_eventQueue[idx].tradeType  = tradeType;
   g_eventQueue[idx].volume     = vol;
   g_eventQueue[idx].auxVolume  = auxVol;
   g_eventQueue[idx].price      = price;
   g_eventQueue[idx].stopLimit  = stopLimit;
   g_eventQueue[idx].sl         = sl;
   g_eventQueue[idx].tp         = tp;
   g_eventQueue[idx].typeTime   = typeTime;
   g_eventQueue[idx].expiration = expiration;
   g_eventQueue[idx].magic      = magic;
   g_eventQueue[idx].eventTime  = TimeLocal();
   g_eventQueue[idx].comment    = SanitizeField(comment);

   LogMsg(StringFormat("Event #%I64d [%s] SrcID=%I64d Sym=%s Vol=%.2f",
          g_lastEventId, evType, sourceId, symbol, vol));
}

bool SaveEventQueue()
{
   int total = ArraySize(g_eventQueue);
   string lines[];
   ArrayResize(lines, total);

   for(int i = 0; i < total; i++)
   {
      lines[i] = StringFormat("EVT|%I64d|%s|%I64d|%s|%d|%.8f|%.8f|%.8f|%.8f|%.8f|%.8f|%d|%I64d|%I64d|%I64d|%s",
         g_eventQueue[i].eventId,
         g_eventQueue[i].eventType,
         g_eventQueue[i].sourceId,
         g_eventQueue[i].symbol,
         g_eventQueue[i].tradeType,
         g_eventQueue[i].volume,
         g_eventQueue[i].auxVolume,
         g_eventQueue[i].price,
         g_eventQueue[i].stopLimit,
         g_eventQueue[i].sl,
         g_eventQueue[i].tp,
         g_eventQueue[i].typeTime,
         (long)g_eventQueue[i].expiration,
         g_eventQueue[i].magic,
         (long)g_eventQueue[i].eventTime,
         g_eventQueue[i].comment);
   }

   return AtomicWriteLines(FILE_EVENTS, lines, total, "EVENTS");
}

void LoadEventQueue()
{
   ArrayResize(g_eventQueue, 0);
   string lines[];
   int count = 0;
   if(!ReadValidatedLines(FILE_EVENTS, lines, count))
      return;

   for(int i = 0; i < count; i++)
   {
      string cols[];
      int c = StringSplit(lines[i], '|', cols);
      if(c < 17 || cols[0] != "EVT")
         continue;

      int idx = ArraySize(g_eventQueue);
      ArrayResize(g_eventQueue, idx + 1);
      g_eventQueue[idx].eventId    = StringToInteger(cols[1]);
      g_eventQueue[idx].eventType  = cols[2];
      g_eventQueue[idx].sourceId   = StringToInteger(cols[3]);
      g_eventQueue[idx].symbol     = cols[4];
      g_eventQueue[idx].tradeType  = (int)StringToInteger(cols[5]);
      g_eventQueue[idx].volume     = StringToDouble(cols[6]);
      g_eventQueue[idx].auxVolume  = StringToDouble(cols[7]);
      g_eventQueue[idx].price      = StringToDouble(cols[8]);
      g_eventQueue[idx].stopLimit  = StringToDouble(cols[9]);
      g_eventQueue[idx].sl         = StringToDouble(cols[10]);
      g_eventQueue[idx].tp         = StringToDouble(cols[11]);
      g_eventQueue[idx].typeTime   = (int)StringToInteger(cols[12]);
      g_eventQueue[idx].expiration = (datetime)StringToInteger(cols[13]);
      g_eventQueue[idx].magic      = StringToInteger(cols[14]);
      g_eventQueue[idx].eventTime  = (datetime)StringToInteger(cols[15]);
      g_eventQueue[idx].comment    = cols[16];

      if(g_eventQueue[idx].eventId > g_lastEventId)
         g_lastEventId = g_eventQueue[idx].eventId;
   }
}

void ReadAckAndPruneEvents()
{
   string lines[];
   int count = 0;
   if(!ReadValidatedLines(FILE_ACK, lines, count))
      return;

   for(int i = 0; i < count; i++)
   {
      string cols[];
      int c = StringSplit(lines[i], '|', cols);
      if(c >= 3 && cols[0] == "ACK")
      {
         long ackId = StringToInteger(cols[1]);
         if(ackId > g_lastAckEventId)
            g_lastAckEventId = ackId;
      }
   }

   if(g_lastAckEventId <= 0)
      return;

   int total = ArraySize(g_eventQueue);
   if(total == 0)
      return;

   SEventRecord kept[];
   int keptCount = 0;
   bool pruned = false;

   for(int i = 0; i < total; i++)
   {
      if(g_eventQueue[i].eventId <= g_lastAckEventId)
      {
         pruned = true;
         continue;
      }
      ArrayResize(kept, keptCount + 1);
      kept[keptCount] = g_eventQueue[i];
      keptCount++;
   }

   if(pruned)
   {
      ArrayResize(g_eventQueue, keptCount);
      for(int i = 0; i < keptCount; i++)
         g_eventQueue[i] = kept[i];
      SaveEventQueue();
   }
}

bool SaveSourceState()
{
   int posCount = ArraySize(g_prevPos);
   int ordCount = ArraySize(g_prevOrd);
   int totalLines = 1 + posCount + ordCount;
   string lines[];
   ArrayResize(lines, totalLines);

   lines[0] = StringFormat("META|%I64d|%I64d|%I64d|%I64d",
      AccountInfoInteger(ACCOUNT_LOGIN),
      g_seqId,
      g_lastEventId,
      g_lastAckEventId);

   int idx = 1;
   for(int i = 0; i < posCount; i++)
   {
      lines[idx] = StringFormat("POS|%I64d|%I64u|%s|%d|%.8f|%.8f|%.8f|%.8f|%I64d|%I64d|%s",
         g_prevPos[i].posId,
         g_prevPos[i].ticket,
         g_prevPos[i].symbol,
         g_prevPos[i].type,
         g_prevPos[i].volume,
         g_prevPos[i].openPrice,
         g_prevPos[i].sl,
         g_prevPos[i].tp,
         g_prevPos[i].magic,
         (long)g_prevPos[i].openTime,
         g_prevPos[i].comment);
      idx++;
   }

   for(int i = 0; i < ordCount; i++)
   {
      lines[idx] = StringFormat("ORD|%I64u|%s|%d|%.8f|%.8f|%.8f|%.8f|%.8f|%d|%I64d|%I64d|%I64d|%s",
         g_prevOrd[i].ticket,
         g_prevOrd[i].symbol,
         g_prevOrd[i].type,
         g_prevOrd[i].volume,
         g_prevOrd[i].priceOpen,
         g_prevOrd[i].priceStopLimit,
         g_prevOrd[i].sl,
         g_prevOrd[i].tp,
         g_prevOrd[i].typeTime,
         (long)g_prevOrd[i].expiration,
         g_prevOrd[i].magic,
         (long)g_prevOrd[i].setupTime,
         g_prevOrd[i].comment);
      idx++;
   }

   return AtomicWriteLines(FILE_SRC_STATE, lines, totalLines, "SRC_STATE");
}

bool LoadSourceState()
{
   ArrayResize(g_prevPos, 0);
   ArrayResize(g_prevOrd, 0);

   string lines[];
   int count = 0;
   if(!ReadValidatedLines(FILE_SRC_STATE, lines, count))
      return false;

   long savedLogin = 0;
   int posCount = 0;
   int ordCount = 0;

   for(int i = 0; i < count; i++)
   {
      string cols[];
      int c = StringSplit(lines[i], '|', cols);
      if(c < 2)
         continue;

      if(cols[0] == "META" && c >= 5)
      {
         savedLogin       = StringToInteger(cols[1]);
         g_seqId          = StringToInteger(cols[2]);
         long evId        = StringToInteger(cols[3]);
         long ackId       = StringToInteger(cols[4]);
         if(evId > g_lastEventId)
            g_lastEventId = evId;
         if(ackId > g_lastAckEventId)
            g_lastAckEventId = ackId;
      }
      else if(cols[0] == "POS" && c >= 12)
      {
         ArrayResize(g_prevPos, posCount + 1);
         g_prevPos[posCount].posId     = StringToInteger(cols[1]);
         g_prevPos[posCount].ticket    = (ulong)StringToInteger(cols[2]);
         g_prevPos[posCount].symbol    = cols[3];
         g_prevPos[posCount].type      = (int)StringToInteger(cols[4]);
         g_prevPos[posCount].volume    = StringToDouble(cols[5]);
         g_prevPos[posCount].openPrice = StringToDouble(cols[6]);
         g_prevPos[posCount].sl        = StringToDouble(cols[7]);
         g_prevPos[posCount].tp        = StringToDouble(cols[8]);
         g_prevPos[posCount].magic     = StringToInteger(cols[9]);
         g_prevPos[posCount].openTime  = (datetime)StringToInteger(cols[10]);
         g_prevPos[posCount].comment   = cols[11];
         posCount++;
      }
      else if(cols[0] == "ORD" && c >= 14)
      {
         ArrayResize(g_prevOrd, ordCount + 1);
         g_prevOrd[ordCount].ticket         = (ulong)StringToInteger(cols[1]);
         g_prevOrd[ordCount].symbol         = cols[2];
         g_prevOrd[ordCount].type           = (int)StringToInteger(cols[3]);
         g_prevOrd[ordCount].volume         = StringToDouble(cols[4]);
         g_prevOrd[ordCount].priceOpen      = StringToDouble(cols[5]);
         g_prevOrd[ordCount].priceStopLimit = StringToDouble(cols[6]);
         g_prevOrd[ordCount].sl             = StringToDouble(cols[7]);
         g_prevOrd[ordCount].tp             = StringToDouble(cols[8]);
         g_prevOrd[ordCount].typeTime       = (int)StringToInteger(cols[9]);
         g_prevOrd[ordCount].expiration     = (datetime)StringToInteger(cols[10]);
         g_prevOrd[ordCount].magic          = StringToInteger(cols[11]);
         g_prevOrd[ordCount].setupTime      = (datetime)StringToInteger(cols[12]);
         g_prevOrd[ordCount].comment        = cols[13];
         ordCount++;
      }
   }

   if(savedLogin != 0 && savedLogin != AccountInfoInteger(ACCOUNT_LOGIN))
   {
      ArrayResize(g_prevPos, 0);
      ArrayResize(g_prevOrd, 0);
      return false;
   }

   return true;
}

bool PublishSnapshot(const SPositionInfo &currPos[], const SOrderInfo &currOrd[])
{
   g_seqId++;
   int posCount = ArraySize(currPos);
   int ordCount = ArraySize(currOrd);
   int totalLines = 1 + posCount + ordCount;
   string lines[];
   ArrayResize(lines, totalLines);

   long login = AccountInfoInteger(ACCOUNT_LOGIN);
   long marginMode = AccountInfoInteger(ACCOUNT_MARGIN_MODE);
   datetime nowLocal = TimeLocal();

   lines[0] = StringFormat("SNAP|%I64d|%I64d|%I64d|%I64d|%d|%d|%I64d",
      g_seqId,
      (long)nowLocal,
      login,
      marginMode,
      posCount,
      ordCount,
      g_lastEventId);

   int idx = 1;
   for(int i = 0; i < posCount; i++)
   {
      lines[idx] = StringFormat("POS|%I64d|%I64u|%s|%d|%.8f|%.8f|%.8f|%.8f|%I64d|%I64d|%s",
         currPos[i].posId,
         currPos[i].ticket,
         currPos[i].symbol,
         currPos[i].type,
         currPos[i].volume,
         currPos[i].openPrice,
         currPos[i].sl,
         currPos[i].tp,
         currPos[i].magic,
         (long)currPos[i].openTime,
         currPos[i].comment);
      idx++;
   }

   for(int i = 0; i < ordCount; i++)
   {
      lines[idx] = StringFormat("ORD|%I64u|%s|%d|%.8f|%.8f|%.8f|%.8f|%.8f|%d|%I64d|%I64d|%I64d|%s",
         currOrd[i].ticket,
         currOrd[i].symbol,
         currOrd[i].type,
         currOrd[i].volume,
         currOrd[i].priceOpen,
         currOrd[i].priceStopLimit,
         currOrd[i].sl,
         currOrd[i].tp,
         currOrd[i].typeTime,
         (long)currOrd[i].expiration,
         currOrd[i].magic,
         (long)currOrd[i].setupTime,
         currOrd[i].comment);
      idx++;
   }

   if(AtomicWriteLines(FILE_SNAPSHOT, lines, totalLines, "SNAPSHOT"))
   {
      g_lastSnapshotTs = nowLocal;
      return true;
   }
   return false;
}

bool PublishStatus(int posCount, int ordCount)
{
   datetime nowLocal = TimeLocal();
   datetime nowServer = TimeCurrent();
   long connected = TerminalInfoInteger(TERMINAL_CONNECTED);
   long login = AccountInfoInteger(ACCOUNT_LOGIN);
   long marginMode = AccountInfoInteger(ACCOUNT_MARGIN_MODE);

   string lines[];
   ArrayResize(lines, 1);
   lines[0] = StringFormat("STATUS|%I64d|%I64d|%I64d|%I64d|%I64d|%d|%d|%I64d|%I64d",
      (long)nowLocal,
      (long)nowServer,
      connected,
      login,
      marginMode,
      posCount,
      ordCount,
      g_seqId,
      g_lastEventId);

   if(AtomicWriteLines(FILE_STATUS, lines, 1, "STATUS"))
   {
      g_lastHeartbeatTs = nowLocal;
      g_commStatus = (connected == 1) ? "ONLINE / FILE_OK" : "TERMINAL_DISCONNECTED";
      return true;
   }
   g_commStatus = "FILE_WRITE_ERROR";
   return false;
}

bool DetectChangesAndGenerateEvents(const SPositionInfo &currPos[], const SOrderInfo &currOrd[])
{
   bool hasNewEvents = false;
   int prevPosCount = ArraySize(g_prevPos);
   int currPosCount = ArraySize(currPos);
   int prevOrdCount = ArraySize(g_prevOrd);
   int currOrdCount = ArraySize(currOrd);

   for(int i = 0; i < prevPosCount; i++)
   {
      int currIdx = FindPosIndex(currPos, g_prevPos[i].posId);
      if(currIdx < 0)
      {
         EnqueueEvent("POS_CLOSE",
            g_prevPos[i].posId,
            g_prevPos[i].symbol,
            g_prevPos[i].type,
            g_prevPos[i].volume,
            0.0,
            g_prevPos[i].openPrice,
            0.0,
            g_prevPos[i].sl,
            g_prevPos[i].tp,
            0,
            0,
            g_prevPos[i].magic,
            g_prevPos[i].comment);
         hasNewEvents = true;
      }
      else
      {
         double pt = SymbolInfoDouble(currPos[currIdx].symbol, SYMBOL_POINT);
         if(pt <= 0.0)
            pt = 0.00001;

         double volDiff = currPos[currIdx].volume - g_prevPos[i].volume;
         if(volDiff < -0.0000001)
         {
            double closedVol = MathAbs(volDiff);
            EnqueueEvent("POS_PARTIAL_CLOSE",
               currPos[currIdx].posId,
               currPos[currIdx].symbol,
               currPos[currIdx].type,
               closedVol,
               g_prevPos[i].volume,
               currPos[currIdx].openPrice,
               0.0,
               currPos[currIdx].sl,
               currPos[currIdx].tp,
               0,
               0,
               currPos[currIdx].magic,
               currPos[currIdx].comment);
            hasNewEvents = true;
         }
         else if(volDiff > 0.0000001)
         {
            EnqueueEvent("POS_SCALE_IN",
               currPos[currIdx].posId,
               currPos[currIdx].symbol,
               currPos[currIdx].type,
               volDiff,
               g_prevPos[i].volume,
               currPos[currIdx].openPrice,
               0.0,
               currPos[currIdx].sl,
               currPos[currIdx].tp,
               0,
               0,
               currPos[currIdx].magic,
               currPos[currIdx].comment);
            hasNewEvents = true;
         }

         bool slChanged = (MathAbs(currPos[currIdx].sl - g_prevPos[i].sl) > pt * 0.5);
         bool tpChanged = (MathAbs(currPos[currIdx].tp - g_prevPos[i].tp) > pt * 0.5);

         if(slChanged || tpChanged)
         {
            string modType = "POS_MOD_SLTP";
            if(slChanged && !tpChanged)
               modType = "POS_MOD_SL";
            else if(!slChanged && tpChanged)
               modType = "POS_MOD_TP";

            EnqueueEvent(modType,
               currPos[currIdx].posId,
               currPos[currIdx].symbol,
               currPos[currIdx].type,
               currPos[currIdx].volume,
               0.0,
               currPos[currIdx].openPrice,
               0.0,
               currPos[currIdx].sl,
               currPos[currIdx].tp,
               0,
               0,
               currPos[currIdx].magic,
               currPos[currIdx].comment);
            hasNewEvents = true;
         }
      }
   }

   for(int i = 0; i < currPosCount; i++)
   {
      int prevIdx = FindPosIndex(g_prevPos, currPos[i].posId);
      if(prevIdx < 0)
      {
         int fromOrdIdx = FindOrdIndex(g_prevOrd, (ulong)currPos[i].posId);
         string evName = (fromOrdIdx >= 0) ? "ORD_TRIGGERED" : "POS_OPEN";

         EnqueueEvent(evName,
            currPos[i].posId,
            currPos[i].symbol,
            currPos[i].type,
            currPos[i].volume,
            0.0,
            currPos[i].openPrice,
            0.0,
            currPos[i].sl,
            currPos[i].tp,
            0,
            0,
            currPos[i].magic,
            currPos[i].comment);
         hasNewEvents = true;
      }
   }

   for(int i = 0; i < prevOrdCount; i++)
   {
      int currIdx = FindOrdIndex(currOrd, g_prevOrd[i].ticket);
      if(currIdx < 0)
      {
         int triggeredPosIdx = FindPosIndex(currPos, (long)g_prevOrd[i].ticket);
         if(triggeredPosIdx < 0)
         {
            EnqueueEvent("ORD_DELETE",
               (long)g_prevOrd[i].ticket,
               g_prevOrd[i].symbol,
               g_prevOrd[i].type,
               g_prevOrd[i].volume,
               0.0,
               g_prevOrd[i].priceOpen,
               g_prevOrd[i].priceStopLimit,
               g_prevOrd[i].sl,
               g_prevOrd[i].tp,
               g_prevOrd[i].typeTime,
               g_prevOrd[i].expiration,
               g_prevOrd[i].magic,
               g_prevOrd[i].comment);
            hasNewEvents = true;
         }
      }
      else
      {
         double pt = SymbolInfoDouble(currOrd[currIdx].symbol, SYMBOL_POINT);
         if(pt <= 0.0)
            pt = 0.00001;

         bool priceChanged = (MathAbs(currOrd[currIdx].priceOpen - g_prevOrd[i].priceOpen) > pt * 0.5);
         bool limitChanged = (MathAbs(currOrd[currIdx].priceStopLimit - g_prevOrd[i].priceStopLimit) > pt * 0.5);
         bool slChanged    = (MathAbs(currOrd[currIdx].sl - g_prevOrd[i].sl) > pt * 0.5);
         bool tpChanged    = (MathAbs(currOrd[currIdx].tp - g_prevOrd[i].tp) > pt * 0.5);
         bool volChanged   = (MathAbs(currOrd[currIdx].volume - g_prevOrd[i].volume) > 0.0000001);
         bool expChanged   = (currOrd[currIdx].expiration != g_prevOrd[i].expiration || currOrd[currIdx].typeTime != g_prevOrd[i].typeTime);

         if(priceChanged || limitChanged || slChanged || tpChanged || volChanged || expChanged)
         {
            EnqueueEvent("ORD_MODIFY",
               (long)currOrd[currIdx].ticket,
               currOrd[currIdx].symbol,
               currOrd[currIdx].type,
               currOrd[currIdx].volume,
               0.0,
               currOrd[currIdx].priceOpen,
               currOrd[currIdx].priceStopLimit,
               currOrd[currIdx].sl,
               currOrd[currIdx].tp,
               currOrd[currIdx].typeTime,
               currOrd[currIdx].expiration,
               currOrd[currIdx].magic,
               currOrd[currIdx].comment);
            hasNewEvents = true;
         }
      }
   }

   for(int i = 0; i < currOrdCount; i++)
   {
      int prevIdx = FindOrdIndex(g_prevOrd, currOrd[i].ticket);
      if(prevIdx < 0)
      {
         EnqueueEvent("ORD_OPEN",
            (long)currOrd[i].ticket,
            currOrd[i].symbol,
            currOrd[i].type,
            currOrd[i].volume,
            0.0,
            currOrd[i].priceOpen,
            currOrd[i].priceStopLimit,
            currOrd[i].sl,
            currOrd[i].tp,
            currOrd[i].typeTime,
            currOrd[i].expiration,
            currOrd[i].magic,
            currOrd[i].comment);
         hasNewEvents = true;
      }
   }

   return hasNewEvents;
}

void CopyPosArray(const SPositionInfo &src[], SPositionInfo &dst[])
{
   int n = ArraySize(src);
   ArrayResize(dst, n);
   for(int i = 0; i < n; i++)
      dst[i] = src[i];
}

void CopyOrdArray(const SOrderInfo &src[], SOrderInfo &dst[])
{
   int n = ArraySize(src);
   ArrayResize(dst, n);
   for(int i = 0; i < n; i++)
      dst[i] = src[i];
}

void UpdateChartComment(int posCount, int ordCount)
{
   long login = AccountInfoInteger(ACCOUNT_LOGIN);
   string modeStr = (AccountInfoInteger(ACCOUNT_MARGIN_MODE) == ACCOUNT_MARGIN_MODE_RETAIL_HEDGING) ? "HEDGING" : "NETTING";
   string snapTime = (g_lastSnapshotTs > 0) ? TimeToString(g_lastSnapshotTs, TIME_DATE | TIME_SECONDS) : "N/A";

   string text = StringFormat(
      "=== YANAMIKU MT5 SOURCE MONITOR ===\n"
      "Source Account Login : %I64d (%s)\n"
      "Jumlah Posisi        : %d\n"
      "Jumlah Pending Order : %d\n"
      "Last Snapshot Time   : %s (Seq #%I64d)\n"
      "Last Event ID        : %I64d (Queue: %d | Ack: %I64d)\n"
      "Communication Status : %s",
      login,
      modeStr,
      posCount,
      ordCount,
      snapTime,
      g_seqId,
      g_lastEventId,
      ArraySize(g_eventQueue),
      g_lastAckEventId,
      g_commStatus
   );
   Comment(text);
}

void RunSyncCycle(bool forceHeartbeat)
{
   if(g_isSyncing)
      return;
   g_isSyncing = true;

   ReadAckAndPruneEvents();

   SPositionInfo currPos[];
   SOrderInfo    currOrd[];
   CollectLivePositions(currPos);
   CollectLiveOrders(currOrd);

   bool changed = DetectChangesAndGenerateEvents(currPos, currOrd);

   if(changed)
   {
      if(SaveEventQueue())
      {
         CopyPosArray(currPos, g_prevPos);
         CopyOrdArray(currOrd, g_prevOrd);
         SaveSourceState();
         PublishSnapshot(currPos, currOrd);
      }
   }
   else
   {
      if(g_lastSnapshotTs == 0 || (TimeLocal() - g_lastSnapshotTs) >= 2)
         PublishSnapshot(currPos, currOrd);
   }

   int hbSec = MathMax(1, InpHeartbeatIntervalMs / 1000);
   if(forceHeartbeat || changed || g_lastHeartbeatTs == 0 ||
      (int)(GetTickCount64() % (ulong)MathMax(1, InpHeartbeatIntervalMs)) < InpSyncIntervalMs ||
      (TimeLocal() - g_lastHeartbeatTs) >= hbSec)
   {
      PublishStatus(ArraySize(currPos), ArraySize(currOrd));
   }

   UpdateChartComment(ArraySize(currPos), ArraySize(currOrd));
   g_isSyncing = false;
}

int OnInit()
{
   if(InpSyncIntervalMs < 20 || InpSyncIntervalMs > 10000)
   {
      Print("[YanaMiku-Source] Invalid InpSyncIntervalMs: ", InpSyncIntervalMs);
      return INIT_PARAMETERS_INCORRECT;
   }
   if(InpHeartbeatIntervalMs < 100 || InpHeartbeatIntervalMs > 30000)
   {
      Print("[YanaMiku-Source] Invalid InpHeartbeatIntervalMs: ", InpHeartbeatIntervalMs);
      return INIT_PARAMETERS_INCORRECT;
   }
   if(InpSourceMagicFilter < 0)
   {
      Print("[YanaMiku-Source] Invalid InpSourceMagicFilter: ", InpSourceMagicFilter);
      return INIT_PARAMETERS_INCORRECT;
   }

   if(!EnsureCopierFolder())
   {
      Print("[YanaMiku-Source] Failed to create FILE_COMMON\\", COPIER_FOLDER);
      return INIT_FAILED;
   }

   LoadEventQueue();
   bool stateRestored = LoadSourceState();

   SPositionInfo initPos[];
   SOrderInfo    initOrd[];
   CollectLivePositions(initPos);
   CollectLiveOrders(initOrd);

   if(!stateRestored)
   {
      CopyPosArray(initPos, g_prevPos);
      CopyOrdArray(initOrd, g_prevOrd);
      SaveSourceState();
      LogMsg("Initialized fresh baseline from active positions/orders.");
   }
   else
   {
      LogMsg("Restored prior Source baseline; checking offline deltas.");
   }

   RunSyncCycle(true);
   EventSetMillisecondTimer(InpSyncIntervalMs);
   LogMsg("SourceMonitor started in strict read-only mode.");
   return INIT_SUCCEEDED;
}

void OnDeinit(const int reason)
{
   (void)reason;
   EventKillTimer();
   SaveSourceState();
   Comment("");
   LogMsg("SourceMonitor stopped.");
}

void OnTick()
{
   RunSyncCycle(false);
}

void OnTimer()
{
   RunSyncCycle(false);
}

void OnTradeTransaction(const MqlTradeTransaction &trans, const MqlTradeRequest &request, const MqlTradeResult &result)
{
   (void)trans;
   (void)request;
   (void)result;
   RunSyncCycle(false);
}
