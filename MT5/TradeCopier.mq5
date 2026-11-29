#property copyright "YanaMiku Digital Solutions"
#property link      "https://github.com/YanaMiku-BOTz"
#property version   "1.00"

#include <Trade\Trade.mqh>

input bool   InpCopierEnabled       = true;
input double InpLotMultiplier       = 1.0;
input double InpFixedLot            = 0.0;
input bool   InpCopySL              = true;
input bool   InpCopyTP              = true;
input bool   InpCopyPendingOrders   = true;
input bool   InpCopyPartialClose    = true;
input bool   InpCopyMarketPositions = true;
input long   InpCopyMagicNumber     = 202611;
input long   InpSourceMagicFilter   = 0;
input string InpSymbolSuffix        = "";
input string InpSymbolPrefix        = "";
input int    InpSyncIntervalMs      = 100;
input int    InpRetryIntervalMs     = 300;
input int    InpMaxRetry            = 3;
input int    InpMaxSlippagePoints   = 30;
input int    InpMaxSpreadPoints     = 50;
input bool   InpLogEnabled          = true;

#define COPIER_FOLDER   "YanaMikuCopier"
#define FILE_SNAPSHOT   "YanaMikuCopier\\snapshot.dat"
#define FILE_EVENTS     "YanaMikuCopier\\events.dat"
#define FILE_MAPPING    "YanaMikuCopier\\mapping.dat"
#define FILE_STATUS     "YanaMikuCopier\\status.dat"
#define FILE_ACK        "YanaMikuCopier\\ack.dat"
#define PROTO_VERSION   "V1"

struct SSrcPos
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

struct SSrcOrd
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

struct SSrcEvent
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

struct SMapRecord
{
   string   kind;
   long     sourceId;
   ulong    destTicket;
   long     destPosId;
   string   srcSymbol;
   string   destSymbol;
   int      direction;
   double   srcVol;
   double   destVol;
   double   lastSL;
   double   lastTP;
   double   lastPrice;
   string   status;
   datetime updatedTime;
};

struct SEventAudit
{
   long     eventId;
   string   eventType;
   long     sourceId;
   string   status;
   ulong    destTicket;
   int      attempts;
   datetime updatedTime;
   string   message;
};

struct SSourceHealth
{
   bool     online;
   bool     terminalConnected;
   long     login;
   long     marginMode;
   int      posCount;
   int      ordCount;
   long     seqId;
   long     lastEventId;
   datetime heartbeatLocal;
   string   statusLabel;
};

CTrade        m_trade;
SMapRecord    g_maps[];
SEventAudit   g_audits[];
SSourceHealth g_srcHealth;

long     g_lastProcessedEventId = 0;
long     g_lastSnapshotSeq      = 0;
datetime g_lastSyncTime         = 0;
datetime g_lastReconcileTime    = 0;
int      g_successOps           = 0;
int      g_failedOps            = 0;
string   g_lastError            = "NONE";
string   g_nettingWarning       = "";
bool     g_isProcessing         = false;

void LogMsg(const string msg)
{
   if(InpLogEnabled)
      Print("[YanaMiku-Copier] ", msg);
}

void SetLastErrorMsg(const string err)
{
   g_lastError = err;
   Print("[YanaMiku-Copier][ERROR] ", err);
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

bool IsNettingAccount()
{
   long mode = AccountInfoInteger(ACCOUNT_MARGIN_MODE);
   return (mode == ACCOUNT_MARGIN_MODE_RETAIL_NETTING || mode == ACCOUNT_MARGIN_MODE_EXCHANGE);
}

int FindMapIndex(const string kind, long sourceId)
{
   int total = ArraySize(g_maps);
   for(int i = 0; i < total; i++)
   {
      if(g_maps[i].kind == kind && g_maps[i].sourceId == sourceId)
         return i;
   }
   return -1;
}

int FindAuditIndex(long eventId)
{
   int total = ArraySize(g_audits);
   for(int i = 0; i < total; i++)
   {
      if(g_audits[i].eventId == eventId)
         return i;
   }
   return -1;
}

void PruneOldAudits()
{
   int total = ArraySize(g_audits);
   if(total <= 500)
      return;

   int keepFrom = total - 300;
   SEventAudit trimmed[];
   int newCount = total - keepFrom;
   ArrayResize(trimmed, newCount);
   for(int i = 0; i < newCount; i++)
      trimmed[i] = g_audits[keepFrom + i];

   ArrayResize(g_audits, newCount);
   for(int i = 0; i < newCount; i++)
      g_audits[i] = trimmed[i];
}

bool SaveMappingAndAudit()
{
   PruneOldAudits();
   int mapCount = ArraySize(g_maps);
   int audCount = ArraySize(g_audits);
   int totalLines = 1 + mapCount + audCount;

   string lines[];
   ArrayResize(lines, totalLines);

   lines[0] = StringFormat("META|%I64d|%I64d|%I64d|%d|%d",
      AccountInfoInteger(ACCOUNT_LOGIN),
      (long)TimeLocal(),
      g_lastProcessedEventId,
      g_successOps,
      g_failedOps);

   int idx = 1;
   for(int i = 0; i < mapCount; i++)
   {
      lines[idx] = StringFormat("MAP|%s|%I64d|%I64u|%I64d|%s|%s|%d|%.8f|%.8f|%.8f|%.8f|%.8f|%s|%I64d",
         g_maps[i].kind,
         g_maps[i].sourceId,
         g_maps[i].destTicket,
         g_maps[i].destPosId,
         g_maps[i].srcSymbol,
         g_maps[i].destSymbol,
         g_maps[i].direction,
         g_maps[i].srcVol,
         g_maps[i].destVol,
         g_maps[i].lastSL,
         g_maps[i].lastTP,
         g_maps[i].lastPrice,
         g_maps[i].status,
         (long)g_maps[i].updatedTime);
      idx++;
   }

   for(int i = 0; i < audCount; i++)
   {
      lines[idx] = StringFormat("EVT|%I64d|%s|%I64d|%s|%I64u|%d|%I64d|%s",
         g_audits[i].eventId,
         g_audits[i].eventType,
         g_audits[i].sourceId,
         g_audits[i].status,
         g_audits[i].destTicket,
         g_audits[i].attempts,
         (long)g_audits[i].updatedTime,
         SanitizeField(g_audits[i].message));
      idx++;
   }

   return AtomicWriteLines(FILE_MAPPING, lines, totalLines, "MAPPING");
}

void LoadMappingAndAudit()
{
   ArrayResize(g_maps, 0);
   ArrayResize(g_audits, 0);

   string lines[];
   int count = 0;
   if(!ReadValidatedLines(FILE_MAPPING, lines, count))
      return;

   long savedLogin = 0;
   int mapIdx = 0;
   int audIdx = 0;

   for(int i = 0; i < count; i++)
   {
      string cols[];
      int c = StringSplit(lines[i], '|', cols);
      if(c < 2)
         continue;

      if(cols[0] == "META" && c >= 6)
      {
         savedLogin             = StringToInteger(cols[1]);
         g_lastProcessedEventId = StringToInteger(cols[3]);
         g_successOps           = (int)StringToInteger(cols[4]);
         g_failedOps            = (int)StringToInteger(cols[5]);
      }
      else if(cols[0] == "MAP" && c >= 15)
      {
         ArrayResize(g_maps, mapIdx + 1);
         g_maps[mapIdx].kind        = cols[1];
         g_maps[mapIdx].sourceId    = StringToInteger(cols[2]);
         g_maps[mapIdx].destTicket  = (ulong)StringToInteger(cols[3]);
         g_maps[mapIdx].destPosId   = StringToInteger(cols[4]);
         g_maps[mapIdx].srcSymbol   = cols[5];
         g_maps[mapIdx].destSymbol  = cols[6];
         g_maps[mapIdx].direction   = (int)StringToInteger(cols[7]);
         g_maps[mapIdx].srcVol      = StringToDouble(cols[8]);
         g_maps[mapIdx].destVol     = StringToDouble(cols[9]);
         g_maps[mapIdx].lastSL      = StringToDouble(cols[10]);
         g_maps[mapIdx].lastTP      = StringToDouble(cols[11]);
         g_maps[mapIdx].lastPrice   = StringToDouble(cols[12]);
         g_maps[mapIdx].status      = cols[13];
         g_maps[mapIdx].updatedTime = (datetime)StringToInteger(cols[14]);
         mapIdx++;
      }
      else if(cols[0] == "EVT" && c >= 9)
      {
         ArrayResize(g_audits, audIdx + 1);
         g_audits[audIdx].eventId     = StringToInteger(cols[1]);
         g_audits[audIdx].eventType   = cols[2];
         g_audits[audIdx].sourceId    = StringToInteger(cols[3]);
         g_audits[audIdx].status      = cols[4];
         g_audits[audIdx].destTicket  = (ulong)StringToInteger(cols[5]);
         g_audits[audIdx].attempts    = (int)StringToInteger(cols[6]);
         g_audits[audIdx].updatedTime = (datetime)StringToInteger(cols[7]);
         g_audits[audIdx].message     = cols[8];
         audIdx++;
      }
   }

   if(savedLogin != 0 && savedLogin != AccountInfoInteger(ACCOUNT_LOGIN))
   {
      ArrayResize(g_maps, 0);
      ArrayResize(g_audits, 0);
      g_lastProcessedEventId = 0;
   }
}

void UpsertMap(const string kind, long sourceId, ulong destTicket, long destPosId,
               const string srcSym, const string destSym, int dir,
               double srcVol, double destVol, double sl, double tp, double price, const string status)
{
   int idx = FindMapIndex(kind, sourceId);
   if(idx < 0)
   {
      idx = ArraySize(g_maps);
      ArrayResize(g_maps, idx + 1);
   }

   g_maps[idx].kind        = kind;
   g_maps[idx].sourceId    = sourceId;
   g_maps[idx].destTicket  = destTicket;
   g_maps[idx].destPosId   = destPosId;
   g_maps[idx].srcSymbol   = srcSym;
   g_maps[idx].destSymbol  = destSym;
   g_maps[idx].direction   = dir;
   g_maps[idx].srcVol      = srcVol;
   g_maps[idx].destVol     = destVol;
   g_maps[idx].lastSL      = sl;
   g_maps[idx].lastTP      = tp;
   g_maps[idx].lastPrice   = price;
   g_maps[idx].status      = status;
   g_maps[idx].updatedTime = TimeLocal();
}

void UpsertAudit(long eventId, const string evType, long sourceId, const string status,
                 ulong destTicket, int attempts, const string msg)
{
   int idx = FindAuditIndex(eventId);
   if(idx < 0)
   {
      idx = ArraySize(g_audits);
      ArrayResize(g_audits, idx + 1);
   }

   g_audits[idx].eventId     = eventId;
   g_audits[idx].eventType   = evType;
   g_audits[idx].sourceId    = sourceId;
   g_audits[idx].status      = status;
   g_audits[idx].destTicket  = destTicket;
   g_audits[idx].attempts    = attempts;
   g_audits[idx].updatedTime = TimeLocal();
   g_audits[idx].message     = msg;
}

void WriteAck(long confirmedEventId)
{
   if(confirmedEventId <= 0)
      return;
   string lines[];
   ArrayResize(lines, 1);
   lines[0] = StringFormat("ACK|%I64d|%I64d|%I64d",
      confirmedEventId,
      (long)TimeLocal(),
      AccountInfoInteger(ACCOUNT_LOGIN));
   AtomicWriteLines(FILE_ACK, lines, 1, "ACK");
}

bool TrySelectSymbol(const string sym)
{
   if(StringLen(sym) == 0)
      return false;
   if(SymbolSelect(sym, true))
   {
      long mode = SymbolInfoInteger(sym, SYMBOL_TRADE_MODE);
      if(mode != SYMBOL_TRADE_MODE_DISABLED)
         return true;
   }
   return false;
}

string StripCommonSuffix(const string sym)
{
   string suffixes[] = {".raw", ".pro", ".ecn", ".std", ".i", ".m", ".c", "_i", "m", "c"};
   int count = ArraySize(suffixes);
   int symLen = StringLen(sym);

   for(int i = 0; i < count; i++)
   {
      int sLen = StringLen(suffixes[i]);
      if(symLen > sLen + 4)
      {
         string tail = StringSubstr(sym, symLen - sLen, sLen);
         if(tail == suffixes[i])
            return StringSubstr(sym, 0, symLen - sLen);
      }
   }
   return sym;
}

string ResolveDestinationSymbol(const string srcSymbol)
{
   string directMapped = InpSymbolPrefix + srcSymbol + InpSymbolSuffix;
   if(TrySelectSymbol(directMapped))
      return directMapped;

   string base = StripCommonSuffix(srcSymbol);
   string baseMapped = InpSymbolPrefix + base + InpSymbolSuffix;
   if(TrySelectSymbol(baseMapped))
      return baseMapped;

   if(TrySelectSymbol(srcSymbol))
      return srcSymbol;

   return "";
}

double NormalizeVolume(const string sym, double rawVol)
{
   double minVol  = SymbolInfoDouble(sym, SYMBOL_VOLUME_MIN);
   double maxVol  = SymbolInfoDouble(sym, SYMBOL_VOLUME_MAX);
   double stepVol = SymbolInfoDouble(sym, SYMBOL_VOLUME_STEP);

   if(stepVol <= 0.0)
      stepVol = 0.01;
   if(minVol <= 0.0)
      minVol = stepVol;
   if(maxVol <= 0.0)
      maxVol = 100.0;

   double steps = MathRound(rawVol / stepVol);
   double normVol = steps * stepVol;

   if(normVol < minVol)
      normVol = minVol;
   if(normVol > maxVol)
      normVol = maxVol;

   int digits = 2;
   if(stepVol >= 1.0)
      digits = 0;
   else if(stepVol >= 0.1)
      digits = 1;
   else if(stepVol >= 0.01)
      digits = 2;
   else
      digits = 3;

   return NormalizeDouble(normVol, digits);
}

double CalculateDestinationVolume(const string destSym, double srcVol)
{
   double raw = (InpFixedLot > 0.0) ? InpFixedLot : (srcVol * InpLotMultiplier);
   return NormalizeVolume(destSym, raw);
}

ENUM_ORDER_TYPE_FILLING GetBrokerFillingMode(const string sym)
{
   long filling = SymbolInfoInteger(sym, SYMBOL_FILLING_MODE);
   if((filling & SYMBOL_FILLING_FOK) == SYMBOL_FILLING_FOK)
      return ORDER_FILLING_FOK;
   if((filling & SYMBOL_FILLING_IOC) == SYMBOL_FILLING_IOC)
      return ORDER_FILLING_IOC;
   return ORDER_FILLING_RETURN;
}

bool CheckSpreadValid(const string sym)
{
   if(InpMaxSpreadPoints <= 0)
      return true;
   long spread = SymbolInfoInteger(sym, SYMBOL_SPREAD);
   if(spread > InpMaxSpreadPoints)
   {
      SetLastErrorMsg(StringFormat("Spread too high on %s: %I64d > %d", sym, spread, InpMaxSpreadPoints));
      return false;
   }
   return true;
}

bool CheckSymbolTradePermission(const string sym, bool isBuy)
{
   long mode = SymbolInfoInteger(sym, SYMBOL_TRADE_MODE);
   if(mode == SYMBOL_TRADE_MODE_DISABLED || mode == SYMBOL_TRADE_MODE_CLOSEONLY)
      return false;
   if(isBuy && mode == SYMBOL_TRADE_MODE_SHORTONLY)
      return false;
   if(!isBuy && mode == SYMBOL_TRADE_MODE_LONGONLY)
      return false;
   return true;
}

void SanitizeStopsForMarket(const string sym, bool isBuy, double refPrice, double &sl, double &tp)
{
   int digits = (int)SymbolInfoInteger(sym, SYMBOL_DIGITS);
   double pt = SymbolInfoDouble(sym, SYMBOL_POINT);
   long stopsLevel = SymbolInfoInteger(sym, SYMBOL_TRADE_STOPS_LEVEL);
   double minDist = (double)stopsLevel * pt;

   if(sl > 0.0)
   {
      sl = NormalizeDouble(sl, digits);
      if(isBuy && (refPrice - sl) < minDist)
         sl = NormalizeDouble(refPrice - minDist - pt, digits);
      if(!isBuy && (sl - refPrice) < minDist)
         sl = NormalizeDouble(refPrice + minDist + pt, digits);
   }

   if(tp > 0.0)
   {
      tp = NormalizeDouble(tp, digits);
      if(isBuy && (tp - refPrice) < minDist)
         tp = NormalizeDouble(refPrice + minDist + pt, digits);
      if(!isBuy && (refPrice - tp) < minDist)
         tp = NormalizeDouble(refPrice - minDist - pt, digits);
   }
}

bool IsFreezeLevelViolated(const string sym, double refPrice, double currentSL, double currentTP)
{
   long freezeLevel = SymbolInfoInteger(sym, SYMBOL_TRADE_FREEZE_LEVEL);
   if(freezeLevel <= 0)
      return false;

   double pt = SymbolInfoDouble(sym, SYMBOL_POINT);
   double minFreeze = (double)freezeLevel * pt;

   if(currentSL > 0.0 && MathAbs(refPrice - currentSL) < minFreeze)
      return true;
   if(currentTP > 0.0 && MathAbs(refPrice - currentTP) < minFreeze)
      return true;

   return false;
}

string BuildOrderComment(long eventId, long sourceId)
{
   string raw = StringFormat("YMC_%I64d_%I64d", eventId, sourceId);
   if(StringLen(raw) > 31)
      raw = StringSubstr(raw, 0, 31);
   return raw;
}

bool FindLivePositionByCommentOrId(const string tagComment, long targetPosId, ulong &outTicket, long &outPosId, double &outVol)
{
   int total = PositionsTotal();
   for(int i = 0; i < total; i++)
   {
      ulong ticket = PositionGetTicket(i);
      if(ticket == 0 || !PositionSelectByTicket(ticket))
         continue;

      long magic = PositionGetInteger(POSITION_MAGIC);
      if(magic != InpCopyMagicNumber)
         continue;

      long posId = PositionGetInteger(POSITION_IDENTIFIER);
      string cmt = PositionGetString(POSITION_COMMENT);

      if((targetPosId > 0 && posId == targetPosId) || (StringLen(tagComment) > 0 && cmt == tagComment))
      {
         outTicket = ticket;
         outPosId  = posId;
         outVol    = PositionGetDouble(POSITION_VOLUME);
         return true;
      }
   }
   return false;
}

bool FindLiveOrderByComment(const string tagComment, ulong &outTicket)
{
   int total = OrdersTotal();
   for(int i = 0; i < total; i++)
   {
      ulong ticket = OrderGetTicket(i);
      if(ticket == 0 || !OrderSelect(ticket))
         continue;

      if(OrderGetInteger(ORDER_MAGIC) != InpCopyMagicNumber)
         continue;

      if(OrderGetString(ORDER_COMMENT) == tagComment)
      {
         outTicket = ticket;
         return true;
      }
   }
   return false;
}

bool FindDealInHistoryByComment(const string tagComment, ulong &outOrderTicket, long &outPosId)
{
   datetime fromTime = TimeCurrent() - 86400;
   if(!HistorySelect(fromTime, TimeCurrent() + 3600))
      return false;

   int deals = HistoryDealsTotal();
   for(int i = deals - 1; i >= 0; i--)
   {
      ulong dealTicket = HistoryDealGetTicket(i);
      if(dealTicket == 0)
         continue;
      if(HistoryDealGetInteger(dealTicket, DEAL_MAGIC) != InpCopyMagicNumber)
         continue;
      if(HistoryDealGetString(dealTicket, DEAL_COMMENT) == tagComment)
      {
         outOrderTicket = (ulong)HistoryDealGetInteger(dealTicket, DEAL_ORDER);
         outPosId       = HistoryDealGetInteger(dealTicket, DEAL_POSITION_ID);
         return true;
      }
   }
   return false;
}

bool ResolveExecutedPosition(ulong resultOrder, ulong resultDeal, const string tagComment,
                             const string destSym, int dir, ulong &outTicket, long &outPosId)
{
   outTicket = 0;
   outPosId  = 0;

   if(resultDeal > 0 && HistoryDealSelect(resultDeal))
      outPosId = HistoryDealGetInteger(resultDeal, DEAL_POSITION_ID);

   if(outPosId == 0 && resultOrder > 0)
      outPosId = (long)resultOrder;

   double dummyVol = 0.0;
   if(FindLivePositionByCommentOrId(tagComment, outPosId, outTicket, outPosId, dummyVol))
      return true;

   int total = PositionsTotal();
   for(int i = total - 1; i >= 0; i--)
   {
      ulong ticket = PositionGetTicket(i);
      if(ticket == 0 || !PositionSelectByTicket(ticket))
         continue;
      if(PositionGetInteger(POSITION_MAGIC) != InpCopyMagicNumber)
         continue;
      if(PositionGetString(POSITION_SYMBOL) != destSym)
         continue;
      int pDir = (PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY) ? 1 : -1;
      if(pDir == dir)
      {
         outTicket = ticket;
         outPosId  = PositionGetInteger(POSITION_IDENTIFIER);
         return true;
      }
   }

   return false;
}

int CountActiveMappedOnSymbol(const string destSym)
{
   int count = 0;
   int total = ArraySize(g_maps);
   for(int i = 0; i < total; i++)
   {
      if(g_maps[i].kind == "POS" && g_maps[i].status == "ACTIVE" && g_maps[i].destSymbol == destSym)
         count++;
   }
   return count;
}

bool ExecuteOpenMarket(long eventId, long sourceId, const string srcSym, int srcPosType,
                       double srcVol, double srcSL, double srcTP, ulong &outTicket, long &outPosId,
                       string &outDestSym, double &outDestVol, string &outMsg)
{
   outDestSym = ResolveDestinationSymbol(srcSym);
   if(StringLen(outDestSym) == 0)
   {
      outMsg = "Symbol not found: " + srcSym;
      return false;
   }

   bool isBuy = (srcPosType == POSITION_TYPE_BUY);
   if(!CheckSymbolTradePermission(outDestSym, isBuy))
   {
      outMsg = "Trading disabled for symbol: " + outDestSym;
      return false;
   }

   if(!CheckSpreadValid(outDestSym))
   {
      outMsg = g_lastError;
      return false;
   }

   outDestVol = CalculateDestinationVolume(outDestSym, srcVol);
   string tagComment = BuildOrderComment(eventId, sourceId);

   m_trade.SetExpertMagicNumber((ulong)InpCopyMagicNumber);
   m_trade.SetDeviationInPoints((ulong)InpMaxSlippagePoints);
   m_trade.SetTypeFilling(GetBrokerFillingMode(outDestSym));
   m_trade.SetAsyncMode(false);

   ENUM_ORDER_TYPE orderType = isBuy ? ORDER_TYPE_BUY : ORDER_TYPE_SELL;

   for(int attempt = 1; attempt <= InpMaxRetry + 1; attempt++)
   {
      double execPrice = isBuy ? SymbolInfoDouble(outDestSym, SYMBOL_ASK) : SymbolInfoDouble(outDestSym, SYMBOL_BID);
      double sl = InpCopySL ? srcSL : 0.0;
      double tp = InpCopyTP ? srcTP : 0.0;
      SanitizeStopsForMarket(outDestSym, isBuy, execPrice, sl, tp);

      bool ok = m_trade.PositionOpen(outDestSym, orderType, outDestVol, execPrice, sl, tp, tagComment);
      uint ret = m_trade.ResultRetcode();

      if(ok && (ret == TRADE_RETCODE_DONE || ret == TRADE_RETCODE_DONE_PARTIAL || ret == TRADE_RETCODE_PLACED))
      {
         ResolveExecutedPosition(m_trade.ResultOrder(), m_trade.ResultDeal(), tagComment, outDestSym, isBuy ? 1 : -1, outTicket, outPosId);
         outMsg = StringFormat("Opened %s %.2f @ %.5f (ret=%u)", outDestSym, outDestVol, execPrice, ret);
         return true;
      }

      outMsg = StringFormat("Open failed ret=%u (%s)", ret, m_trade.ResultRetcodeDescription());
      if(attempt <= InpMaxRetry)
         Sleep(InpRetryIntervalMs);
   }

   return false;
}

bool ExecuteCloseMarket(ulong destTicket, long destPosId, const string destSym, double mappedVol, string &outMsg)
{
   if(IsNettingAccount())
   {
      int activeOnSym = CountActiveMappedOnSymbol(destSym);
      if(activeOnSym > 1)
      {
         ulong liveTicket = 0;
         long liveId = 0;
         double liveVol = 0.0;
         if(FindLivePositionByCommentOrId("", destPosId, liveTicket, liveId, liveVol) && liveVol > mappedVol + 0.0000001)
         {
            double closeVol = NormalizeVolume(destSym, mappedVol);
            m_trade.SetExpertMagicNumber((ulong)InpCopyMagicNumber);
            m_trade.SetDeviationInPoints((ulong)InpMaxSlippagePoints);
            m_trade.SetTypeFilling(GetBrokerFillingMode(destSym));

            for(int attempt = 1; attempt <= InpMaxRetry + 1; attempt++)
            {
               if(m_trade.PositionClosePartial(liveTicket, closeVol, (ulong)InpMaxSlippagePoints))
               {
                  uint ret = m_trade.ResultRetcode();
                  if(ret == TRADE_RETCODE_DONE || ret == TRADE_RETCODE_DONE_PARTIAL)
                  {
                     outMsg = StringFormat("Netting partial close %.2f on %s", closeVol, destSym);
                     return true;
                  }
               }
               if(attempt <= InpMaxRetry)
                  Sleep(InpRetryIntervalMs);
            }
            outMsg = StringFormat("Netting partial close failed ret=%u", m_trade.ResultRetcode());
            return false;
         }
      }
   }

   ulong liveTicket = 0;
   long liveId = 0;
   double liveVol = 0.0;
   if(!FindLivePositionByCommentOrId("", destPosId, liveTicket, liveId, liveVol))
   {
      if(PositionSelectByTicket(destTicket))
         liveTicket = destTicket;
      else
      {
         outMsg = "Position already closed on Destination";
         return true;
      }
   }

   m_trade.SetExpertMagicNumber((ulong)InpCopyMagicNumber);
   m_trade.SetDeviationInPoints((ulong)InpMaxSlippagePoints);
   m_trade.SetTypeFilling(GetBrokerFillingMode(destSym));

   for(int attempt = 1; attempt <= InpMaxRetry + 1; attempt++)
   {
      if(m_trade.PositionClose(liveTicket, (ulong)InpMaxSlippagePoints))
      {
         uint ret = m_trade.ResultRetcode();
         if(ret == TRADE_RETCODE_DONE || ret == TRADE_RETCODE_DONE_PARTIAL)
         {
            outMsg = StringFormat("Closed ticket %I64u (ret=%u)", liveTicket, ret);
            return true;
         }
      }
      outMsg = StringFormat("Close failed ret=%u (%s)", m_trade.ResultRetcode(), m_trade.ResultRetcodeDescription());
      if(attempt <= InpMaxRetry)
         Sleep(InpRetryIntervalMs);
   }

   return false;
}

bool ExecutePartialClose(ulong destTicket, long destPosId, const string destSym,
                         double srcClosedVol, double srcPrevVol, double mappedDestVol,
                         double &outRemainingDestVol, string &outMsg)
{
   outRemainingDestVol = mappedDestVol;
   if(!InpCopyPartialClose)
   {
      outMsg = "Partial close disabled by input";
      return true;
   }

   ulong liveTicket = 0;
   long liveId = 0;
   double liveVol = 0.0;
   if(!FindLivePositionByCommentOrId("", destPosId, liveTicket, liveId, liveVol))
   {
      if(PositionSelectByTicket(destTicket))
      {
         liveTicket = destTicket;
         liveVol = PositionGetDouble(POSITION_VOLUME);
      }
      else
      {
         outRemainingDestVol = 0.0;
         outMsg = "Position not found for partial close";
         return false;
      }
   }

   double ratio = (srcPrevVol > 0.0) ? (srcClosedVol / srcPrevVol) : 0.0;
   double targetClose = (InpFixedLot > 0.0) ? (mappedDestVol * ratio) : (srcClosedVol * InpLotMultiplier);
   double minVol = SymbolInfoDouble(destSym, SYMBOL_VOLUME_MIN);
   double closeVol = NormalizeVolume(destSym, targetClose);

   if(closeVol >= mappedDestVol - minVol * 0.5)
   {
      if(mappedDestVol > minVol)
         closeVol = NormalizeVolume(destSym, mappedDestVol - minVol);
      else
      {
         outMsg = "Skipped partial close: volume already at broker minimum";
         return true;
      }
   }

   if(closeVol < minVol)
   {
      outMsg = "Skipped partial close: calculated volume below minimum";
      return true;
   }

   m_trade.SetExpertMagicNumber((ulong)InpCopyMagicNumber);
   m_trade.SetDeviationInPoints((ulong)InpMaxSlippagePoints);
   m_trade.SetTypeFilling(GetBrokerFillingMode(destSym));

   for(int attempt = 1; attempt <= InpMaxRetry + 1; attempt++)
   {
      if(m_trade.PositionClosePartial(liveTicket, closeVol, (ulong)InpMaxSlippagePoints))
      {
         uint ret = m_trade.ResultRetcode();
         if(ret == TRADE_RETCODE_DONE || ret == TRADE_RETCODE_DONE_PARTIAL)
         {
            outRemainingDestVol = MathMax(0.0, mappedDestVol - closeVol);
            outMsg = StringFormat("Partial closed %.2f on %s (rem %.2f)", closeVol, destSym, outRemainingDestVol);
            return true;
         }
      }
      outMsg = StringFormat("Partial close failed ret=%u (%s)", m_trade.ResultRetcode(), m_trade.ResultRetcodeDescription());
      if(attempt <= InpMaxRetry)
         Sleep(InpRetryIntervalMs);
   }

   return false;
}

bool ExecuteModifyPosition(ulong destTicket, long destPosId, const string destSym,
                           double srcSL, double srcTP, string &outMsg)
{
   if(!InpCopySL && !InpCopyTP)
   {
      outMsg = "SL and TP copy disabled";
      return true;
   }

   ulong liveTicket = 0;
   long liveId = 0;
   double liveVol = 0.0;
   if(!FindLivePositionByCommentOrId("", destPosId, liveTicket, liveId, liveVol))
   {
      if(PositionSelectByTicket(destTicket))
         liveTicket = destTicket;
      else
      {
         outMsg = "Position not found for SL/TP modify";
         return false;
      }
   }

   if(!PositionSelectByTicket(liveTicket))
   {
      outMsg = "Failed selecting position ticket";
      return false;
   }

   bool isBuy = (PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY);
   double currSL = PositionGetDouble(POSITION_SL);
   double currTP = PositionGetDouble(POSITION_TP);
   double refPrice = isBuy ? SymbolInfoDouble(destSym, SYMBOL_BID) : SymbolInfoDouble(destSym, SYMBOL_ASK);

   if(IsFreezeLevelViolated(destSym, refPrice, currSL, currTP))
   {
      outMsg = "Modify blocked by broker Freeze Level";
      return false;
   }

   double newSL = InpCopySL ? srcSL : currSL;
   double newTP = InpCopyTP ? srcTP : currTP;
   SanitizeStopsForMarket(destSym, isBuy, refPrice, newSL, newTP);

   int digits = (int)SymbolInfoInteger(destSym, SYMBOL_DIGITS);
   double pt = SymbolInfoDouble(destSym, SYMBOL_POINT);
   newSL = (newSL > 0.0) ? NormalizeDouble(newSL, digits) : 0.0;
   newTP = (newTP > 0.0) ? NormalizeDouble(newTP, digits) : 0.0;

   if(MathAbs(newSL - currSL) < pt * 0.5 && MathAbs(newTP - currTP) < pt * 0.5)
   {
      outMsg = "SL/TP already synchronized";
      return true;
   }

   m_trade.SetExpertMagicNumber((ulong)InpCopyMagicNumber);

   for(int attempt = 1; attempt <= InpMaxRetry + 1; attempt++)
   {
      if(m_trade.PositionModify(liveTicket, newSL, newTP))
      {
         uint ret = m_trade.ResultRetcode();
         if(ret == TRADE_RETCODE_DONE)
         {
            outMsg = StringFormat("Modified SL=%.5f TP=%.5f", newSL, newTP);
            return true;
         }
      }
      outMsg = StringFormat("Modify failed ret=%u (%s)", m_trade.ResultRetcode(), m_trade.ResultRetcodeDescription());
      if(attempt <= InpMaxRetry)
         Sleep(InpRetryIntervalMs);
   }

   return false;
}

bool ExecuteOpenPending(long eventId, long sourceId, const string srcSym, int ordTypeInt,
                        double srcVol, double priceOpen, double stopLimit,
                        double srcSL, double srcTP, int typeTimeInt, datetime expiration,
                        ulong &outTicket, string &outDestSym, double &outDestVol, string &outMsg)
{
   outDestSym = ResolveDestinationSymbol(srcSym);
   if(StringLen(outDestSym) == 0)
   {
      outMsg = "Symbol not found: " + srcSym;
      return false;
   }

   ENUM_ORDER_TYPE ordType = (ENUM_ORDER_TYPE)ordTypeInt;
   bool isBuy = (ordType == ORDER_TYPE_BUY_LIMIT || ordType == ORDER_TYPE_BUY_STOP || ordType == ORDER_TYPE_BUY_STOP_LIMIT);

   if(!CheckSymbolTradePermission(outDestSym, isBuy))
   {
      outMsg = "Trading disabled for pending symbol: " + outDestSym;
      return false;
   }

   outDestVol = CalculateDestinationVolume(outDestSym, srcVol);
   int digits = (int)SymbolInfoInteger(outDestSym, SYMBOL_DIGITS);
   double normPrice = NormalizeDouble(priceOpen, digits);
   double normLimit = (stopLimit > 0.0) ? NormalizeDouble(stopLimit, digits) : 0.0;
   double sl = InpCopySL ? srcSL : 0.0;
   double tp = InpCopyTP ? srcTP : 0.0;
   double refForStops = (normLimit > 0.0) ? normLimit : normPrice;
   SanitizeStopsForMarket(outDestSym, isBuy, refForStops, sl, tp);

   ENUM_ORDER_TYPE_TIME typeTime = (ENUM_ORDER_TYPE_TIME)typeTimeInt;
   string tagComment = BuildOrderComment(eventId, sourceId);

   m_trade.SetExpertMagicNumber((ulong)InpCopyMagicNumber);
   m_trade.SetDeviationInPoints((ulong)InpMaxSlippagePoints);
   m_trade.SetTypeFilling(GetBrokerFillingMode(outDestSym));

   for(int attempt = 1; attempt <= InpMaxRetry + 1; attempt++)
   {
      if(m_trade.OrderOpen(outDestSym, ordType, outDestVol, normLimit, normPrice, sl, tp, typeTime, expiration, tagComment))
      {
         uint ret = m_trade.ResultRetcode();
         if(ret == TRADE_RETCODE_DONE || ret == TRADE_RETCODE_PLACED)
         {
            outTicket = m_trade.ResultOrder();
            if(outTicket == 0)
               FindLiveOrderByComment(tagComment, outTicket);
            outMsg = StringFormat("Pending opened %s @ %.5f (ticket %I64u)", outDestSym, normPrice, outTicket);
            return true;
         }
      }
      outMsg = StringFormat("Pending open failed ret=%u (%s)", m_trade.ResultRetcode(), m_trade.ResultRetcodeDescription());
      if(attempt <= InpMaxRetry)
         Sleep(InpRetryIntervalMs);
   }

   return false;
}

bool ExecuteModifyPending(ulong destTicket, const string destSym, double priceOpen, double stopLimit,
                          double srcSL, double srcTP, int typeTimeInt, datetime expiration, string &outMsg)
{
   if(!OrderSelect(destTicket))
   {
      outMsg = "Pending order not found on Destination";
      return false;
   }

   ENUM_ORDER_TYPE ordType = (ENUM_ORDER_TYPE)OrderGetInteger(ORDER_TYPE);
   bool isBuy = (ordType == ORDER_TYPE_BUY_LIMIT || ordType == ORDER_TYPE_BUY_STOP || ordType == ORDER_TYPE_BUY_STOP_LIMIT);

   int digits = (int)SymbolInfoInteger(destSym, SYMBOL_DIGITS);
   double normPrice = NormalizeDouble(priceOpen, digits);
   double normLimit = (stopLimit > 0.0) ? NormalizeDouble(stopLimit, digits) : 0.0;
   double currSL = OrderGetDouble(ORDER_SL);
   double currTP = OrderGetDouble(ORDER_TP);
   double sl = InpCopySL ? srcSL : currSL;
   double tp = InpCopyTP ? srcTP : currTP;
   double refForStops = (normLimit > 0.0) ? normLimit : normPrice;
   SanitizeStopsForMarket(destSym, isBuy, refForStops, sl, tp);

   ENUM_ORDER_TYPE_TIME typeTime = (ENUM_ORDER_TYPE_TIME)typeTimeInt;
   m_trade.SetExpertMagicNumber((ulong)InpCopyMagicNumber);

   for(int attempt = 1; attempt <= InpMaxRetry + 1; attempt++)
   {
      if(m_trade.OrderModify(destTicket, normPrice, sl, tp, typeTime, expiration, normLimit))
      {
         uint ret = m_trade.ResultRetcode();
         if(ret == TRADE_RETCODE_DONE || ret == TRADE_RETCODE_PLACED)
         {
            outMsg = StringFormat("Pending %I64u modified @ %.5f", destTicket, normPrice);
            return true;
         }
      }
      outMsg = StringFormat("Pending modify failed ret=%u (%s)", m_trade.ResultRetcode(), m_trade.ResultRetcodeDescription());
      if(attempt <= InpMaxRetry)
         Sleep(InpRetryIntervalMs);
   }

   return false;
}

bool ExecuteDeletePending(ulong destTicket, string &outMsg)
{
   if(!OrderSelect(destTicket))
   {
      outMsg = "Pending order already removed";
      return true;
   }

   m_trade.SetExpertMagicNumber((ulong)InpCopyMagicNumber);

   for(int attempt = 1; attempt <= InpMaxRetry + 1; attempt++)
   {
      if(m_trade.OrderDelete(destTicket))
      {
         uint ret = m_trade.ResultRetcode();
         if(ret == TRADE_RETCODE_DONE || ret == TRADE_RETCODE_PLACED)
         {
            outMsg = StringFormat("Pending %I64u deleted", destTicket);
            return true;
         }
      }
      outMsg = StringFormat("Pending delete failed ret=%u (%s)", m_trade.ResultRetcode(), m_trade.ResultRetcodeDescription());
      if(attempt <= InpMaxRetry)
         Sleep(InpRetryIntervalMs);
   }

   return false;
}

bool RecoverInFlightEvent(const SEventAudit &aud)
{
   string tagComment = BuildOrderComment(aud.eventId, aud.sourceId);

   ulong livePosTicket = 0;
   long livePosId = 0;
   double livePosVol = 0.0;
   if(FindLivePositionByCommentOrId(tagComment, 0, livePosTicket, livePosId, livePosVol))
   {
      PositionSelectByTicket(livePosTicket);
      string dSym = PositionGetString(POSITION_SYMBOL);
      int dir = (PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY) ? 1 : -1;
      UpsertMap("POS", aud.sourceId, livePosTicket, livePosId, "", dSym, dir,
                livePosVol, livePosVol, PositionGetDouble(POSITION_SL), PositionGetDouble(POSITION_TP),
                PositionGetDouble(POSITION_PRICE_OPEN), "ACTIVE");
      UpsertAudit(aud.eventId, aud.eventType, aud.sourceId, "SUCCESS", livePosTicket, aud.attempts, "Recovered live position after crash");
      return true;
   }

   ulong liveOrdTicket = 0;
   if(FindLiveOrderByComment(tagComment, liveOrdTicket))
   {
      OrderSelect(liveOrdTicket);
      string dSym = OrderGetString(ORDER_SYMBOL);
      ENUM_ORDER_TYPE oType = (ENUM_ORDER_TYPE)OrderGetInteger(ORDER_TYPE);
      int dir = (oType == ORDER_TYPE_BUY_LIMIT || oType == ORDER_TYPE_BUY_STOP || oType == ORDER_TYPE_BUY_STOP_LIMIT) ? 1 : -1;
      double oVol = OrderGetDouble(ORDER_VOLUME_CURRENT);
      UpsertMap("ORD", aud.sourceId, liveOrdTicket, 0, "", dSym, dir,
                oVol, oVol, OrderGetDouble(ORDER_SL), OrderGetDouble(ORDER_TP),
                OrderGetDouble(ORDER_PRICE_OPEN), "ACTIVE");
      UpsertAudit(aud.eventId, aud.eventType, aud.sourceId, "SUCCESS", liveOrdTicket, aud.attempts, "Recovered live pending after crash");
      return true;
   }

   ulong histOrder = 0;
   long histPosId = 0;
   if(FindDealInHistoryByComment(tagComment, histOrder, histPosId))
   {
      UpsertAudit(aud.eventId, aud.eventType, aud.sourceId, "SUCCESS", histOrder, aud.attempts, "Recovered closed deal from history");
      return true;
   }

   return false;
}

void RecoverCrashState()
{
   int total = ArraySize(g_audits);
   bool modified = false;

   for(int i = 0; i < total; i++)
   {
      if(g_audits[i].status == "PROCESSING")
      {
         LogMsg(StringFormat("Recovering in-flight Event #%I64d (%s)", g_audits[i].eventId, g_audits[i].eventType));
         if(RecoverInFlightEvent(g_audits[i]))
            modified = true;
      }
   }

   if(modified)
      SaveMappingAndAudit();
}

void ProcessSingleEvent(const SSrcEvent &ev)
{
   if(InpSourceMagicFilter != 0 && ev.magic != InpSourceMagicFilter)
   {
      UpsertAudit(ev.eventId, ev.eventType, ev.sourceId, "SUCCESS", 0, 0, "Filtered by magic");
      return;
   }

   int audIdx = FindAuditIndex(ev.eventId);
   if(audIdx >= 0)
   {
      if(g_audits[audIdx].status == "SUCCESS")
         return;
      if(g_audits[audIdx].status == "PROCESSING")
      {
         if(RecoverInFlightEvent(g_audits[audIdx]))
            return;
      }
   }

   int prevAttempts = (audIdx >= 0) ? g_audits[audIdx].attempts : 0;
   UpsertAudit(ev.eventId, ev.eventType, ev.sourceId, "PROCESSING", 0, prevAttempts + 1, "Executing");
   SaveMappingAndAudit();

   bool ok = false;
   ulong resultTicket = 0;
   string resultMsg = "";

   if(ev.eventType == "POS_OPEN")
   {
      if(!InpCopyMarketPositions)
      {
         UpsertAudit(ev.eventId, ev.eventType, ev.sourceId, "SUCCESS", 0, prevAttempts + 1, "Market copy disabled");
         return;
      }

      int existingMap = FindMapIndex("POS", ev.sourceId);
      if(existingMap >= 0 && g_maps[existingMap].status == "ACTIVE")
      {
         UpsertAudit(ev.eventId, ev.eventType, ev.sourceId, "SUCCESS", g_maps[existingMap].destTicket, prevAttempts + 1, "Duplicate POS_OPEN prevented");
         return;
      }

      long destPosId = 0;
      string destSym = "";
      double destVol = 0.0;
      int dir = (ev.tradeType == POSITION_TYPE_BUY) ? 1 : -1;

      ok = ExecuteOpenMarket(ev.eventId, ev.sourceId, ev.symbol, ev.tradeType, ev.volume, ev.sl, ev.tp,
                             resultTicket, destPosId, destSym, destVol, resultMsg);
      if(ok)
      {
         UpsertMap("POS", ev.sourceId, resultTicket, destPosId, ev.symbol, destSym, dir,
                   ev.volume, destVol, ev.sl, ev.tp, ev.price, "ACTIVE");
      }
   }
   else if(ev.eventType == "ORD_TRIGGERED")
   {
      int ordMapIdx = FindMapIndex("ORD", ev.sourceId);
      if(ordMapIdx >= 0 && g_maps[ordMapIdx].status == "ACTIVE")
      {
         ulong mappedOrdTicket = g_maps[ordMapIdx].destTicket;
         string destSym = g_maps[ordMapIdx].destSymbol;
         int dir = g_maps[ordMapIdx].direction;

         if(OrderSelect(mappedOrdTicket))
         {
            string delMsg = "";
            ExecuteDeletePending(mappedOrdTicket, delMsg);
            g_maps[ordMapIdx].status = "CLOSED";

            if(InpCopyMarketPositions)
            {
               long destPosId = 0;
               double destVol = 0.0;
               ok = ExecuteOpenMarket(ev.eventId, ev.sourceId, ev.symbol, ev.tradeType, ev.volume, ev.sl, ev.tp,
                                      resultTicket, destPosId, destSym, destVol, resultMsg);
               if(ok)
                  UpsertMap("POS", ev.sourceId, resultTicket, destPosId, ev.symbol, destSym, dir,
                            ev.volume, destVol, ev.sl, ev.tp, ev.price, "ACTIVE");
            }
            else
            {
               ok = true;
               resultMsg = "Pending deleted on trigger; market copy disabled";
            }
         }
         else
         {
            ulong livePosTicket = 0;
            long livePosId = 0;
            double livePosVol = 0.0;
            if(FindLivePositionByCommentOrId("", (long)mappedOrdTicket, livePosTicket, livePosId, livePosVol))
            {
               g_maps[ordMapIdx].status = "CLOSED";
               UpsertMap("POS", ev.sourceId, livePosTicket, livePosId, ev.symbol, destSym, dir,
                         ev.volume, livePosVol, ev.sl, ev.tp, ev.price, "ACTIVE");
               ok = true;
               resultTicket = livePosTicket;
               resultMsg = "Promoted triggered pending order to active position";
            }
            else if(InpCopyMarketPositions)
            {
               g_maps[ordMapIdx].status = "CLOSED";
               long destPosId = 0;
               double destVol = 0.0;
               ok = ExecuteOpenMarket(ev.eventId, ev.sourceId, ev.symbol, ev.tradeType, ev.volume, ev.sl, ev.tp,
                                      resultTicket, destPosId, destSym, destVol, resultMsg);
               if(ok)
                  UpsertMap("POS", ev.sourceId, resultTicket, destPosId, ev.symbol, destSym, dir,
                            ev.volume, destVol, ev.sl, ev.tp, ev.price, "ACTIVE");
            }
         }
      }
      else if(InpCopyMarketPositions)
      {
         long destPosId = 0;
         string destSym = "";
         double destVol = 0.0;
         int dir = (ev.tradeType == POSITION_TYPE_BUY) ? 1 : -1;
         ok = ExecuteOpenMarket(ev.eventId, ev.sourceId, ev.symbol, ev.tradeType, ev.volume, ev.sl, ev.tp,
                                resultTicket, destPosId, destSym, destVol, resultMsg);
         if(ok)
            UpsertMap("POS", ev.sourceId, resultTicket, destPosId, ev.symbol, destSym, dir,
                      ev.volume, destVol, ev.sl, ev.tp, ev.price, "ACTIVE");
      }
      else
      {
         ok = true;
         resultMsg = "Ignored ORD_TRIGGERED (market copy disabled)";
      }
   }
   else if(ev.eventType == "POS_CLOSE")
   {
      int mapIdx = FindMapIndex("POS", ev.sourceId);
      if(mapIdx < 0 || g_maps[mapIdx].status != "ACTIVE")
      {
         ok = true;
         resultMsg = "No active mapped position to close";
      }
      else
      {
         ok = ExecuteCloseMarket(g_maps[mapIdx].destTicket, g_maps[mapIdx].destPosId,
                                 g_maps[mapIdx].destSymbol, g_maps[mapIdx].destVol, resultMsg);
         if(ok)
         {
            resultTicket = g_maps[mapIdx].destTicket;
            g_maps[mapIdx].status = "CLOSED";
            g_maps[mapIdx].destVol = 0.0;
            g_maps[mapIdx].updatedTime = TimeLocal();
         }
      }
   }
   else if(ev.eventType == "POS_PARTIAL_CLOSE")
   {
      int mapIdx = FindMapIndex("POS", ev.sourceId);
      if(mapIdx < 0 || g_maps[mapIdx].status != "ACTIVE")
      {
         ok = false;
         resultMsg = "Missing mapping for partial close";
      }
      else
      {
         double remDestVol = g_maps[mapIdx].destVol;
         ok = ExecutePartialClose(g_maps[mapIdx].destTicket, g_maps[mapIdx].destPosId,
                                  g_maps[mapIdx].destSymbol, ev.volume, ev.auxVolume,
                                  g_maps[mapIdx].destVol, remDestVol, resultMsg);
         if(ok)
         {
            resultTicket = g_maps[mapIdx].destTicket;
            g_maps[mapIdx].srcVol = MathMax(0.0, ev.auxVolume - ev.volume);
            g_maps[mapIdx].destVol = remDestVol;
            g_maps[mapIdx].updatedTime = TimeLocal();
         }
      }
   }
   else if(ev.eventType == "POS_SCALE_IN")
   {
      if(!InpCopyMarketPositions)
      {
         ok = true;
         resultMsg = "Scale-in skipped (market copy disabled)";
      }
      else
      {
         long destPosId = 0;
         string destSym = "";
         double addDestVol = 0.0;
         int dir = (ev.tradeType == POSITION_TYPE_BUY) ? 1 : -1;

         ok = ExecuteOpenMarket(ev.eventId, ev.sourceId, ev.symbol, ev.tradeType, ev.volume, ev.sl, ev.tp,
                                resultTicket, destPosId, destSym, addDestVol, resultMsg);
         if(ok)
         {
            int mapIdx = FindMapIndex("POS", ev.sourceId);
            if(mapIdx >= 0 && g_maps[mapIdx].status == "ACTIVE")
            {
               g_maps[mapIdx].srcVol += ev.volume;
               g_maps[mapIdx].destVol += addDestVol;
               g_maps[mapIdx].updatedTime = TimeLocal();
            }
            else
            {
               UpsertMap("POS", ev.sourceId, resultTicket, destPosId, ev.symbol, destSym, dir,
                         ev.volume, addDestVol, ev.sl, ev.tp, ev.price, "ACTIVE");
            }
         }
      }
   }
   else if(ev.eventType == "POS_MOD_SL" || ev.eventType == "POS_MOD_TP" || ev.eventType == "POS_MOD_SLTP")
   {
      int mapIdx = FindMapIndex("POS", ev.sourceId);
      if(mapIdx < 0 || g_maps[mapIdx].status != "ACTIVE")
      {
         ok = false;
         resultMsg = "Missing mapping for SL/TP modify";
      }
      else
      {
         ok = ExecuteModifyPosition(g_maps[mapIdx].destTicket, g_maps[mapIdx].destPosId,
                                    g_maps[mapIdx].destSymbol, ev.sl, ev.tp, resultMsg);
         if(ok)
         {
            resultTicket = g_maps[mapIdx].destTicket;
            g_maps[mapIdx].lastSL = ev.sl;
            g_maps[mapIdx].lastTP = ev.tp;
            g_maps[mapIdx].updatedTime = TimeLocal();
         }
      }
   }
   else if(ev.eventType == "ORD_OPEN")
   {
      if(!InpCopyPendingOrders)
      {
         UpsertAudit(ev.eventId, ev.eventType, ev.sourceId, "SUCCESS", 0, prevAttempts + 1, "Pending copy disabled");
         return;
      }

      int existingMap = FindMapIndex("ORD", ev.sourceId);
      if(existingMap >= 0 && g_maps[existingMap].status == "ACTIVE")
      {
         UpsertAudit(ev.eventId, ev.eventType, ev.sourceId, "SUCCESS", g_maps[existingMap].destTicket, prevAttempts + 1, "Duplicate ORD_OPEN prevented");
         return;
      }

      string destSym = "";
      double destVol = 0.0;
      ENUM_ORDER_TYPE oType = (ENUM_ORDER_TYPE)ev.tradeType;
      int dir = (oType == ORDER_TYPE_BUY_LIMIT || oType == ORDER_TYPE_BUY_STOP || oType == ORDER_TYPE_BUY_STOP_LIMIT) ? 1 : -1;

      ok = ExecuteOpenPending(ev.eventId, ev.sourceId, ev.symbol, ev.tradeType, ev.volume,
                              ev.price, ev.stopLimit, ev.sl, ev.tp, ev.typeTime, ev.expiration,
                              resultTicket, destSym, destVol, resultMsg);
      if(ok)
      {
         UpsertMap("ORD", ev.sourceId, resultTicket, 0, ev.symbol, destSym, dir,
                   ev.volume, destVol, ev.sl, ev.tp, ev.price, "ACTIVE");
      }
   }
   else if(ev.eventType == "ORD_MODIFY")
   {
      int mapIdx = FindMapIndex("ORD", ev.sourceId);
      if(mapIdx < 0 || g_maps[mapIdx].status != "ACTIVE")
      {
         ok = false;
         resultMsg = "Missing mapping for pending modify";
      }
      else
      {
         ok = ExecuteModifyPending(g_maps[mapIdx].destTicket, g_maps[mapIdx].destSymbol,
                                   ev.price, ev.stopLimit, ev.sl, ev.tp, ev.typeTime, ev.expiration, resultMsg);
         if(ok)
         {
            resultTicket = g_maps[mapIdx].destTicket;
            g_maps[mapIdx].lastPrice = ev.price;
            g_maps[mapIdx].lastSL = ev.sl;
            g_maps[mapIdx].lastTP = ev.tp;
            g_maps[mapIdx].updatedTime = TimeLocal();
         }
      }
   }
   else if(ev.eventType == "ORD_DELETE")
   {
      int mapIdx = FindMapIndex("ORD", ev.sourceId);
      if(mapIdx < 0 || g_maps[mapIdx].status != "ACTIVE")
      {
         ok = true;
         resultMsg = "No active mapped pending order to delete";
      }
      else
      {
         ok = ExecuteDeletePending(g_maps[mapIdx].destTicket, resultMsg);
         if(ok)
         {
            resultTicket = g_maps[mapIdx].destTicket;
            g_maps[mapIdx].status = "CLOSED";
            g_maps[mapIdx].updatedTime = TimeLocal();
         }
      }
   }
   else
   {
      ok = true;
      resultMsg = "Unknown event ignored: " + ev.eventType;
   }

   if(ok)
   {
      g_successOps++;
      UpsertAudit(ev.eventId, ev.eventType, ev.sourceId, "SUCCESS", resultTicket, prevAttempts + 1, resultMsg);
      LogMsg(StringFormat("Event #%I64d [%s] SUCCESS: %s", ev.eventId, ev.eventType, resultMsg));
   }
   else
   {
      g_failedOps++;
      SetLastErrorMsg(StringFormat("Event #%I64d [%s] FAILED: %s", ev.eventId, ev.eventType, resultMsg));
      UpsertAudit(ev.eventId, ev.eventType, ev.sourceId, "FAILED", resultTicket, prevAttempts + 1, resultMsg);
   }

   SaveMappingAndAudit();
}

void ReadSourceStatus()
{
   g_srcHealth.online = false;
   g_srcHealth.terminalConnected = false;

   string lines[];
   int count = 0;
   if(!ReadValidatedLines(FILE_STATUS, lines, count) || count < 1)
   {
      g_srcHealth.statusLabel = "OFFLINE (NO STATUS FILE)";
      return;
   }

   string cols[];
   int c = StringSplit(lines[0], '|', cols);
   if(c < 10 || cols[0] != "STATUS")
   {
      g_srcHealth.statusLabel = "OFFLINE (INVALID STATUS)";
      return;
   }

   g_srcHealth.heartbeatLocal    = (datetime)StringToInteger(cols[1]);
   g_srcHealth.terminalConnected = (StringToInteger(cols[3]) == 1);
   g_srcHealth.login             = StringToInteger(cols[4]);
   g_srcHealth.marginMode        = StringToInteger(cols[5]);
   g_srcHealth.posCount          = (int)StringToInteger(cols[6]);
   g_srcHealth.ordCount          = (int)StringToInteger(cols[7]);
   g_srcHealth.seqId             = StringToInteger(cols[8]);
   g_srcHealth.lastEventId       = StringToInteger(cols[9]);

   int maxStaleSec = MathMax(5, (InpSyncIntervalMs * 10) / 1000);
   long age = (long)(TimeLocal() - g_srcHealth.heartbeatLocal);

   if(age > maxStaleSec)
   {
      g_srcHealth.online = false;
      g_srcHealth.statusLabel = StringFormat("STALE (%I64ds DELAY)", age);
   }
   else if(!g_srcHealth.terminalConnected)
   {
      g_srcHealth.online = false;
      g_srcHealth.statusLabel = "SOURCE_DISCONNECTED";
   }
   else
   {
      g_srcHealth.online = true;
      string srcMode = (g_srcHealth.marginMode == ACCOUNT_MARGIN_MODE_RETAIL_HEDGING) ? "HEDGING" : "NETTING";
      g_srcHealth.statusLabel = StringFormat("ONLINE (Login %I64d | %s)", g_srcHealth.login, srcMode);
   }
}

void ProcessEventsQueue()
{
   string lines[];
   int count = 0;
   if(!ReadValidatedLines(FILE_EVENTS, lines, count))
      return;

   long highestConfirmedId = g_lastProcessedEventId;

   for(int i = 0; i < count; i++)
   {
      string cols[];
      int c = StringSplit(lines[i], '|', cols);
      if(c < 17 || cols[0] != "EVT")
         continue;

      SSrcEvent ev;
      ev.eventId    = StringToInteger(cols[1]);
      ev.eventType  = cols[2];
      ev.sourceId   = StringToInteger(cols[3]);
      ev.symbol     = cols[4];
      ev.tradeType  = (int)StringToInteger(cols[5]);
      ev.volume     = StringToDouble(cols[6]);
      ev.auxVolume  = StringToDouble(cols[7]);
      ev.price      = StringToDouble(cols[8]);
      ev.stopLimit  = StringToDouble(cols[9]);
      ev.sl         = StringToDouble(cols[10]);
      ev.tp         = StringToDouble(cols[11]);
      ev.typeTime   = (int)StringToInteger(cols[12]);
      ev.expiration = (datetime)StringToInteger(cols[13]);
      ev.magic      = StringToInteger(cols[14]);
      ev.eventTime  = (datetime)StringToInteger(cols[15]);
      ev.comment    = cols[16];

      if(ev.eventId <= g_lastProcessedEventId)
         continue;

      ProcessSingleEvent(ev);

      if(ev.eventId > highestConfirmedId)
         highestConfirmedId = ev.eventId;
   }

   if(highestConfirmedId > g_lastProcessedEventId)
   {
      g_lastProcessedEventId = highestConfirmedId;
      SaveMappingAndAudit();
      WriteAck(g_lastProcessedEventId);
   }
}

int FindSrcPosInSnap(const SSrcPos &arr[], long posId)
{
   int n = ArraySize(arr);
   for(int i = 0; i < n; i++)
   {
      if(arr[i].posId == posId)
         return i;
   }
   return -1;
}

int FindSrcOrdInSnap(const SSrcOrd &arr[], ulong ticket)
{
   int n = ArraySize(arr);
   for(int i = 0; i < n; i++)
   {
      if(arr[i].ticket == ticket)
         return i;
   }
   return -1;
}

void ReconcileWithSnapshot()
{
   if(!g_srcHealth.online)
      return;

   if((TimeLocal() - g_lastReconcileTime) < 3)
      return;

   string lines[];
   int count = 0;
   if(!ReadValidatedLines(FILE_SNAPSHOT, lines, count) || count < 1)
      return;

   string hCols[];
   int hc = StringSplit(lines[0], '|', hCols);
   if(hc < 8 || hCols[0] != "SNAP")
      return;

   long snapSeq = StringToInteger(hCols[1]);
   datetime snapTs = (datetime)StringToInteger(hCols[2]);
   long snapLogin = StringToInteger(hCols[3]);
   long snapLastEventId = StringToInteger(hCols[7]);

   if(snapLogin != g_srcHealth.login || (TimeLocal() - snapTs) > 10)
      return;

   if(snapLastEventId > g_lastProcessedEventId)
      return;

   SSrcPos snapPos[];
   SSrcOrd snapOrd[];
   int posCount = 0;
   int ordCount = 0;

   for(int i = 1; i < count; i++)
   {
      string cols[];
      int c = StringSplit(lines[i], '|', cols);
      if(c < 2)
         continue;

      if(cols[0] == "POS" && c >= 12)
      {
         ArrayResize(snapPos, posCount + 1);
         snapPos[posCount].posId     = StringToInteger(cols[1]);
         snapPos[posCount].ticket    = (ulong)StringToInteger(cols[2]);
         snapPos[posCount].symbol    = cols[3];
         snapPos[posCount].type      = (int)StringToInteger(cols[4]);
         snapPos[posCount].volume    = StringToDouble(cols[5]);
         snapPos[posCount].openPrice = StringToDouble(cols[6]);
         snapPos[posCount].sl        = StringToDouble(cols[7]);
         snapPos[posCount].tp        = StringToDouble(cols[8]);
         snapPos[posCount].magic     = StringToInteger(cols[9]);
         snapPos[posCount].openTime  = (datetime)StringToInteger(cols[10]);
         snapPos[posCount].comment   = cols[11];
         posCount++;
      }
      else if(cols[0] == "ORD" && c >= 14)
      {
         ArrayResize(snapOrd, ordCount + 1);
         snapOrd[ordCount].ticket         = (ulong)StringToInteger(cols[1]);
         snapOrd[ordCount].symbol         = cols[2];
         snapOrd[ordCount].type           = (int)StringToInteger(cols[3]);
         snapOrd[ordCount].volume         = StringToDouble(cols[4]);
         snapOrd[ordCount].priceOpen      = StringToDouble(cols[5]);
         snapOrd[ordCount].priceStopLimit = StringToDouble(cols[6]);
         snapOrd[ordCount].sl             = StringToDouble(cols[7]);
         snapOrd[ordCount].tp             = StringToDouble(cols[8]);
         snapOrd[ordCount].typeTime       = (int)StringToInteger(cols[9]);
         snapOrd[ordCount].expiration     = (datetime)StringToInteger(cols[10]);
         snapOrd[ordCount].magic          = StringToInteger(cols[11]);
         snapOrd[ordCount].setupTime      = (datetime)StringToInteger(cols[12]);
         snapOrd[ordCount].comment        = cols[13];
         ordCount++;
      }
   }

   bool mapChanged = false;
   int totalMaps = ArraySize(g_maps);

   for(int i = 0; i < totalMaps; i++)
   {
      if(g_maps[i].status != "ACTIVE")
         continue;

      if(g_maps[i].kind == "POS")
      {
         int sIdx = FindSrcPosInSnap(snapPos, g_maps[i].sourceId);
         if(sIdx < 0)
         {
            string msg = "";
            if(ExecuteCloseMarket(g_maps[i].destTicket, g_maps[i].destPosId, g_maps[i].destSymbol, g_maps[i].destVol, msg))
            {
               g_maps[i].status = "CLOSED";
               g_maps[i].destVol = 0.0;
               g_maps[i].updatedTime = TimeLocal();
               g_successOps++;
               mapChanged = true;
               LogMsg(StringFormat("Reconcile closed orphan POS SrcID=%I64d", g_maps[i].sourceId));
            }
         }
         else
         {
            ulong liveTicket = 0;
            long liveId = 0;
            double liveVol = 0.0;
            if(!FindLivePositionByCommentOrId("", g_maps[i].destPosId, liveTicket, liveId, liveVol) && !PositionSelectByTicket(g_maps[i].destTicket))
            {
               g_maps[i].status = "CLOSED";
               g_maps[i].destVol = 0.0;
               g_maps[i].updatedTime = TimeLocal();
               mapChanged = true;
               LogMsg(StringFormat("Reconcile marked closed Dest POS SrcID=%I64d", g_maps[i].sourceId));
            }
            else
            {
               double pt = SymbolInfoDouble(g_maps[i].destSymbol, SYMBOL_POINT);
               if(pt <= 0.0)
                  pt = 0.00001;
               bool slDiff = InpCopySL && (MathAbs(snapPos[sIdx].sl - g_maps[i].lastSL) > pt * 0.5);
               bool tpDiff = InpCopyTP && (MathAbs(snapPos[sIdx].tp - g_maps[i].lastTP) > pt * 0.5);
               if(slDiff || tpDiff)
               {
                  string modMsg = "";
                  if(ExecuteModifyPosition(g_maps[i].destTicket, g_maps[i].destPosId, g_maps[i].destSymbol, snapPos[sIdx].sl, snapPos[sIdx].tp, modMsg))
                  {
                     g_maps[i].lastSL = snapPos[sIdx].sl;
                     g_maps[i].lastTP = snapPos[sIdx].tp;
                     g_maps[i].updatedTime = TimeLocal();
                     g_successOps++;
                     mapChanged = true;
                  }
               }
            }
         }
      }
      else if(g_maps[i].kind == "ORD")
      {
         int oIdx = FindSrcOrdInSnap(snapOrd, (ulong)g_maps[i].sourceId);
         if(oIdx < 0)
         {
            string msg = "";
            if(ExecuteDeletePending(g_maps[i].destTicket, msg))
            {
               g_maps[i].status = "CLOSED";
               g_maps[i].updatedTime = TimeLocal();
               g_successOps++;
               mapChanged = true;
               LogMsg(StringFormat("Reconcile removed orphan ORD SrcID=%I64d", g_maps[i].sourceId));
            }
         }
         else if(!OrderSelect(g_maps[i].destTicket))
         {
            g_maps[i].status = "CLOSED";
            g_maps[i].updatedTime = TimeLocal();
            mapChanged = true;
         }
      }
   }

   if(InpCopyMarketPositions)
   {
      for(int i = 0; i < posCount; i++)
      {
         if(InpSourceMagicFilter != 0 && snapPos[i].magic != InpSourceMagicFilter)
            continue;

         int mIdx = FindMapIndex("POS", snapPos[i].posId);
         if(mIdx < 0)
         {
            ulong outTicket = 0;
            long outPosId = 0;
            string destSym = "";
            double destVol = 0.0;
            string msg = "";
            int dir = (snapPos[i].type == POSITION_TYPE_BUY) ? 1 : -1;

            if(ExecuteOpenMarket(0, snapPos[i].posId, snapPos[i].symbol, snapPos[i].type,
                                 snapPos[i].volume, snapPos[i].sl, snapPos[i].tp,
                                 outTicket, outPosId, destSym, destVol, msg))
            {
               UpsertMap("POS", snapPos[i].posId, outTicket, outPosId, snapPos[i].symbol, destSym, dir,
                         snapPos[i].volume, destVol, snapPos[i].sl, snapPos[i].tp, snapPos[i].openPrice, "ACTIVE");
               g_successOps++;
               mapChanged = true;
               LogMsg(StringFormat("Reconcile synced missing POS SrcID=%I64d", snapPos[i].posId));
            }
         }
      }
   }

   if(InpCopyPendingOrders)
   {
      for(int i = 0; i < ordCount; i++)
      {
         if(InpSourceMagicFilter != 0 && snapOrd[i].magic != InpSourceMagicFilter)
            continue;

         int mIdx = FindMapIndex("ORD", (long)snapOrd[i].ticket);
         if(mIdx < 0)
         {
            ulong outTicket = 0;
            string destSym = "";
            double destVol = 0.0;
            string msg = "";
            ENUM_ORDER_TYPE oType = (ENUM_ORDER_TYPE)snapOrd[i].type;
            int dir = (oType == ORDER_TYPE_BUY_LIMIT || oType == ORDER_TYPE_BUY_STOP || oType == ORDER_TYPE_BUY_STOP_LIMIT) ? 1 : -1;

            if(ExecuteOpenPending(0, (long)snapOrd[i].ticket, snapOrd[i].symbol, snapOrd[i].type,
                                  snapOrd[i].volume, snapOrd[i].priceOpen, snapOrd[i].priceStopLimit,
                                  snapOrd[i].sl, snapOrd[i].tp, snapOrd[i].typeTime, snapOrd[i].expiration,
                                  outTicket, destSym, destVol, msg))
            {
               UpsertMap("ORD", (long)snapOrd[i].ticket, outTicket, 0, snapOrd[i].symbol, destSym, dir,
                         snapOrd[i].volume, destVol, snapOrd[i].sl, snapOrd[i].tp, snapOrd[i].priceOpen, "ACTIVE");
               g_successOps++;
               mapChanged = true;
               LogMsg(StringFormat("Reconcile synced missing ORD SrcID=%I64u", snapOrd[i].ticket));
            }
         }
      }
   }

   g_lastSnapshotSeq = snapSeq;
   g_lastReconcileTime = TimeLocal();
   if(mapChanged)
      SaveMappingAndAudit();
}

void UpdateNettingWarning()
{
   if(!IsNettingAccount())
   {
      g_nettingWarning = "";
      return;
   }

   if(g_srcHealth.online && g_srcHealth.marginMode == ACCOUNT_MARGIN_MODE_RETAIL_HEDGING)
      g_nettingWarning = "WARNING: Destination NETTING vs Source HEDGING (Multi-pos same symbol will net)";
   else
      g_nettingWarning = "NOTICE: Destination Account is NETTING mode";
}

void UpdateChartComment()
{
   long login = AccountInfoInteger(ACCOUNT_LOGIN);
   string modeStr = IsNettingAccount() ? "NETTING" : "HEDGING";
   string stateStr = InpCopierEnabled ? "ENABLED" : "PAUSED";

   int activePos = 0;
   int activeOrd = 0;
   int total = ArraySize(g_maps);
   for(int i = 0; i < total; i++)
   {
      if(g_maps[i].status != "ACTIVE")
         continue;
      if(g_maps[i].kind == "POS")
         activePos++;
      else if(g_maps[i].kind == "ORD")
         activeOrd++;
   }

   string syncStr = (g_lastSyncTime > 0) ? TimeToString(g_lastSyncTime, TIME_DATE | TIME_SECONDS) : "N/A";
   string lotMode = (InpFixedLot > 0.0) ? StringFormat("Fixed %.2f", InpFixedLot) : StringFormat("Mult %.2fx", InpLotMultiplier);

   string text = StringFormat(
      "=== YANAMIKU MT5 TRADE COPIER (%s) ===\n"
      "Destination Login    : %I64d (%s | Lot: %s)\n"
      "Source Connection    : %s\n"
      "Copied Positions     : %d\n"
      "Pending Orders       : %d\n"
      "Successful Operations: %d\n"
      "Failed Operations    : %d\n"
      "Last Sync Time       : %s (Last Evt #%I64d)\n"
      "Last Error           : %s",
      stateStr,
      login,
      modeStr,
      lotMode,
      g_srcHealth.statusLabel,
      activePos,
      activeOrd,
      g_successOps,
      g_failedOps,
      syncStr,
      g_lastProcessedEventId,
      g_lastError
   );

   if(StringLen(g_nettingWarning) > 0)
      text += "\n" + g_nettingWarning;

   Comment(text);
}

void RunCopierCycle()
{
   if(g_isProcessing)
      return;
   g_isProcessing = true;

   ReadSourceStatus();
   UpdateNettingWarning();

   if(InpCopierEnabled && TerminalInfoInteger(TERMINAL_CONNECTED) == 1 && TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) == 1)
   {
      ProcessEventsQueue();
      ReconcileWithSnapshot();
      g_lastSyncTime = TimeLocal();
   }
   else if(InpCopierEnabled && TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) == 0)
   {
      g_lastError = "Algo Trading disabled in MT5 Terminal";
   }

   UpdateChartComment();
   g_isProcessing = false;
}

int OnInit()
{
   if(InpSyncIntervalMs < 20 || InpSyncIntervalMs > 10000)
   {
      Print("[YanaMiku-Copier] Invalid InpSyncIntervalMs: ", InpSyncIntervalMs);
      return INIT_PARAMETERS_INCORRECT;
   }
   if(InpRetryIntervalMs < 50 || InpRetryIntervalMs > 10000)
   {
      Print("[YanaMiku-Copier] Invalid InpRetryIntervalMs: ", InpRetryIntervalMs);
      return INIT_PARAMETERS_INCORRECT;
   }
   if(InpMaxRetry < 0 || InpMaxRetry > 20)
   {
      Print("[YanaMiku-Copier] Invalid InpMaxRetry: ", InpMaxRetry);
      return INIT_PARAMETERS_INCORRECT;
   }
   if(InpLotMultiplier <= 0.0 && InpFixedLot <= 0.0)
   {
      Print("[YanaMiku-Copier] Either InpLotMultiplier > 0 or InpFixedLot > 0 is required");
      return INIT_PARAMETERS_INCORRECT;
   }
   if(InpLotMultiplier < 0.0 || InpFixedLot < 0.0)
   {
      Print("[YanaMiku-Copier] Lot settings cannot be negative");
      return INIT_PARAMETERS_INCORRECT;
   }
   if(InpMaxSlippagePoints < 0 || InpMaxSpreadPoints < 0)
   {
      Print("[YanaMiku-Copier] Slippage and Spread limits cannot be negative");
      return INIT_PARAMETERS_INCORRECT;
   }
   if(InpCopyMagicNumber <= 0 || InpSourceMagicFilter < 0)
   {
      Print("[YanaMiku-Copier] Invalid Magic Number configuration");
      return INIT_PARAMETERS_INCORRECT;
   }

   if(!EnsureCopierFolder())
   {
      Print("[YanaMiku-Copier] Failed to create FILE_COMMON\\", COPIER_FOLDER);
      return INIT_FAILED;
   }

   LoadMappingAndAudit();
   RecoverCrashState();

   if(IsNettingAccount())
   {
      Print("[YanaMiku-Copier][WARNING] Destination account uses NETTING mode. Hedging multi-positions on identical symbols will aggregate into a single net position.");
   }

   RunCopierCycle();
   EventSetMillisecondTimer(InpSyncIntervalMs);
   LogMsg("TradeCopier initialized successfully.");
   return INIT_SUCCEEDED;
}

void OnDeinit(const int reason)
{
   (void)reason;
   EventKillTimer();
   SaveMappingAndAudit();
   Comment("");
   LogMsg("TradeCopier stopped.");
}

void OnTick()
{
   RunCopierCycle();
}

void OnTimer()
{
   RunCopierCycle();
}

void OnTradeTransaction(const MqlTradeTransaction &trans, const MqlTradeRequest &request, const MqlTradeResult &result)
{
   (void)trans;
   (void)request;
   (void)result;
}
