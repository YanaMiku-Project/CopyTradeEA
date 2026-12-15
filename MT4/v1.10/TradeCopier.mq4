//+------------------------------------------------------------------+
//|                                                 TradeCopier.mq4  |
//|        YanaMiku MT4 Local Trade Copier  -  DESTINATION EXECUTOR   |
//+------------------------------------------------------------------+
#property copyright   "YanaMiku"
#property version     "1.10"
#property strict
#property description "Destination executor. Attach to the Destination MT4 (login with TRADING password)."
#property description "Reads FILE_COMMON\\YanaMikuCopier[_channel]\\ written by SourceMonitor (MT4 or MT5) and mirrors trades."
#property description "MT4 accounts are always HEDGING: every Source position is copied as its own order."

//--- protocol constants (identical to the MT5 version)
string g_folderName = "YanaMikuCopier";
string g_folder     = "YanaMikuCopier\\";
#define YM_FOLDER_NAME     g_folderName
#define YM_FOLDER          g_folder
#define YM_PROTO_VERSION   1

#define YM_READ_OK         0
#define YM_READ_MISSING    1
#define YM_READ_EMPTY      2
#define YM_READ_CORRUPT    3
#define YM_READ_LOCKED     4

#define SRC_POS            0
#define SRC_ORD            1
#define DST_POS            0
#define DST_ORD            1

#define EV_PENDING         0
#define EV_PROCESSING      1
#define EV_SUCCESS         2
#define EV_FAILED          3

#define EX_OK              0
#define EX_RETRY           1
#define EX_FAIL            2
#define EX_WAIT            3

//--- order time types used inside the protocol (same numbers as MT5 ENUM_ORDER_TYPE_TIME)
#define YM_TIME_GTC            0
#define YM_TIME_DAY            1
#define YM_TIME_SPECIFIED      2
#define YM_TIME_SPECIFIED_DAY  3

//--- inputs
input string InpChannel              = "";         // Channel name (must match the Source EA; empty = default)
input bool   InpCopierEnabled        = true;       // Copier enabled (false = pause everything)
input double InpLotMultiplier        = 1.0;        // Lot multiplier (used when Fixed Lot = 0)
input double InpFixedLot             = 0.0;        // Fixed lot per Source position (0 = disabled)
input bool   InpCopySL               = true;       // Copy Stop Loss
input bool   InpCopyTP               = true;       // Copy Take Profit
input bool   InpCopyPendingOrders    = true;       // Copy pending orders
input bool   InpCopyPartialClose     = true;       // Copy partial closes
input bool   InpCopyMarketPositions  = true;       // Copy market positions
input int    InpCopyMagicNumber      = 20260101;   // Magic number used on Destination orders
input long   InpSourceMagicFilter    = 0;          // Copy only this Source magic (0 = all)
input string InpSymbolPrefix         = "";         // Destination symbol prefix
input string InpSymbolSuffix         = "";         // Destination symbol suffix
input string InpSourceStripPrefix    = "";         // Strip this prefix from Source symbol (optional)
input string InpSourceStripSuffix    = "";         // Strip this suffix from Source symbol (optional)
input int    InpSyncIntervalMs       = 250;        // Sync timer interval (ms)
input int    InpRetryIntervalMs      = 1500;       // Retry interval (ms)
input int    InpMaxRetry             = 5;          // Max retries per operation
input int    InpMaxSlippagePoints    = 30;         // Max slippage (points)
input int    InpMaxSpreadPoints      = 0;          // Max spread for market entries (points, 0 = off)
input int    InpSourceTimeoutSec     = 15;         // Source heartbeat/snapshot timeout (seconds)
input int    InpReconcileIntervalSec = 3;          // Reconciliation interval (seconds)
input bool   InpReconcileClose       = true;       // Close Destination copies whose Source position vanished
input bool   InpSyncExistingOnStart  = true;       // On a fresh start copy positions that already exist on Source
input bool   InpResetOnSourceChange  = false;      // Reset mapping if Source account changes (never closes anything)
input bool   InpLogEnabled           = true;       // Print detailed log

//--- data structures
struct SSnapPos
  {
   ulong  ident;
   ulong  ticket;
   string symbol;
   int    type;
   double volume;
   double priceOpen;
   double sl;
   double tp;
   long   magic;
   long   timeMsc;
   ulong  origOrder;
  };

struct SSnapOrd
  {
   ulong  ticket;
   string symbol;
   int    type;
   double volume;
   double price;
   double stopLimit;
   double sl;
   double tp;
   long   magic;
   long   timeSetup;
   int    expType;
   long   expGmt;
  };

struct SEvent
  {
   ulong  seq;
   long   gmt;
   string type;
   ulong  id;
   ulong  id2;
   string symbol;
   int    otype;
   double vol;
   double vol2;
   double price;
   double price2;
   double sl;
   double tp;
   long   magic;
   int    expType;
   long   expGmt;
  };

struct SMapRow
  {
   int    srcKind;
   ulong  srcId;
   int    dstKind;
   ulong  dstTicket;
   double srcVolInit;
   double srcVolRef;
   long   createdGmt;
   string dstSymbol;
   long   missSince;
  };

struct SIntent
  {
   int    srcKind;
   ulong  srcId;
   long   srvTime;
   string dstSymbol;
   int    type;
   double vol;
  };

struct SEvState
  {
   ulong  seq;
   int    status;
   int    tries;
   long   nextTryMsc;
  };

struct SBackoff
  {
   string key;
   int    tries;
   long   nextMsc;
  };

//--- globals
SSnapPos g_sPos[];
SSnapOrd g_sOrd[];
SEvent   g_events[];
SMapRow  g_map[];
SIntent  g_intents[];
SEvState g_evSt[];
SBackoff g_bo[];

long     g_login            = 0;
string   g_server           = "";
long     g_startMs          = 0;
string   g_session          = "";

//--- source info
bool     g_srcStatusOk      = false;
bool     g_srcOnline        = false;
bool     g_srcReliable      = false;
long     g_srcHb            = 0;
string   g_srcState         = "-";
long     g_srcLogin         = 0;
ulong    g_srcHead          = 0;
ulong    g_srcSnapSeq       = 0;
string   g_srcMsg           = "no data yet";
long     g_lastBlindMs      = 0;
long     g_lastBadReadMs    = 0;

bool     g_snapValid        = false;
ulong    g_snapSeq          = 0;
ulong    g_snapLastSeq      = 0;
long     g_snapGmt          = 0;
long     g_snapLogin        = 0;
string   g_snapServer       = "";
string   g_snapErr          = "";

bool     g_evValid          = false;
ulong    g_evHead           = 0;
string   g_evErr            = "";

//--- destination state
ulong    g_ackSeq           = 0;
long     g_mapSrcLogin      = 0;
bool     g_mapDirty         = false;
bool     g_mapFresh         = true;
bool     g_needBaseline     = false;
bool     g_blocked          = false;
string   g_blockMsg         = "";
int      g_okOps            = 0;
int      g_failOps          = 0;
string   g_lastErr          = "";
datetime g_lastSync         = 0;
long     g_lastReconMs      = 0;
long     g_lastStatusMs     = 0;
long     g_lastCommentMs    = 0;
string   g_state            = "STARTING";
ulong    g_lastSeqSeen      = 0;
bool     g_inCycle          = false;

//--- 64-bit millisecond clock built on GetTickCount (handles 49-day wrap)
uint   g_tickLast = 0;
long   g_tickBase = 0;
long NowMs()
  {
   uint t = GetTickCount();
   if(t < g_tickLast)
      g_tickBase += 4294967296;
   g_tickLast = t;
   return g_tickBase + (long)t;
  }

//--- server time offset (seconds), rounded to 15 minutes. Only updated while ticks are flowing.
long     g_srvOff = 0;
datetime g_lastTc = 0;
long YM_ServerOffsetSec()
  {
   datetime tc = TimeCurrent();
   if(g_lastTc != 0 && tc != g_lastTc && tc > 0)
     {
      double off = (double)((long)tc - (long)TimeGMT());
      long r = (long)(MathRound(off / 900.0) * 900.0);
      if(r >= -14 * 3600 && r <= 14 * 3600)
         g_srvOff = r;
     }
   if(g_lastTc == 0)
      g_lastTc = tc;
   else
      if(tc != 0)
         g_lastTc = tc;
   return g_srvOff;
  }

//+------------------------------------------------------------------+
//| Generic helpers                                                  |
//+------------------------------------------------------------------+
bool YM_SetChannel()
  {
   string c = InpChannel;
   StringTrimLeft(c);
   StringTrimRight(c);
   int n = StringLen(c);
   for(int i = 0; i < n; i++)
     {
      ushort ch = StringGetCharacter(c, i);
      bool ok = (ch >= '0' && ch <= '9') || (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || ch == '_' || ch == '-';
      if(!ok)
        {
         Print("[DST] INIT ERROR: InpChannel may only contain letters, digits, '_' and '-'");
         return false;
        }
     }
   if(n > 0)
     {
      g_folderName = "YanaMikuCopier_" + c;
      g_folder = g_folderName + "\\";
     }
   return true;
  }

void YM_Log(const string msg)
  {
   if(InpLogEnabled)
      Print("[DST] ", msg);
  }

void RecordFail(const string msg)
  {
   g_failOps++;
   g_lastErr = msg;
   Print("[DST] FAIL: ", msg);
  }

string YM_Trim(const string s)
  {
   string r = s;
   StringTrimLeft(r);
   StringTrimRight(r);
   return r;
  }

string YM_Clean(const string s)
  {
   string r = s;
   StringReplace(r, "|", "/");
   StringReplace(r, "\r", " ");
   StringReplace(r, "\n", " ");
   return r;
  }

string YM_D(const double v)
  {
   return DoubleToString(v, 8);
  }

ulong YM_PU(const string s)
  {
   return (ulong)StringToInteger(s);
  }

double YM_PD(const string s)
  {
   return StringToDouble(s);
  }

string YM_ReadText(const int rc)
  {
   switch(rc)
     {
      case YM_READ_OK:      return "OK";
      case YM_READ_MISSING: return "file missing";
      case YM_READ_EMPTY:   return "file empty";
      case YM_READ_CORRUPT: return "file corrupt/incomplete";
      case YM_READ_LOCKED:  return "file locked";
     }
   return "unknown";
  }

void YM_HashAdd(uint &a, uint &b, const string s)
  {
   int n = StringLen(s);
   for(int i = 0; i < n; i++)
     {
      a = (a + (uint)StringGetCharacter(s, i)) % 65521;
      b = (b + a) % 65521;
     }
   a = (a + 10) % 65521;
   b = (b + a) % 65521;
  }

bool YM_WriteFileAtomic(const string name, string &lines[], const int count)
  {
   string tmp = YM_FOLDER + name + ".tmp";
   string dst = YM_FOLDER + name;
   int h = FileOpen(tmp, FILE_WRITE | FILE_TXT | FILE_ANSI | FILE_COMMON);
   if(h == INVALID_HANDLE)
     {
      g_lastErr = "cannot open temp file " + tmp + " err=" + IntegerToString(GetLastError());
      return false;
     }
   uint a = 1, b = 0;
   for(int i = 0; i < count; i++)
     {
      YM_HashAdd(a, b, lines[i]);
      FileWriteString(h, lines[i] + "\r\n");
     }
   uint chk = (b << 16) | a;
   FileWriteString(h, "END|" + IntegerToString(count) + "|" + (string)chk + "\r\n");
   FileFlush(h);
   FileClose(h);
   for(int t = 0; t < 5; t++)
     {
      if(FileMove(tmp, FILE_COMMON, dst, FILE_REWRITE | FILE_COMMON))
         return true;
      Sleep(10);
     }
   g_lastErr = "FileMove failed for " + dst + " err=" + IntegerToString(GetLastError());
   return false;
  }

int YM_ReadFileLines(const string name, string &lines[])
  {
   ArrayResize(lines, 0);
   string path = YM_FOLDER + name;
   if(!FileIsExist(path, FILE_COMMON))
      return YM_READ_MISSING;
   int h = INVALID_HANDLE;
   for(int t = 0; t < 4; t++)
     {
      h = FileOpen(path, FILE_READ | FILE_TXT | FILE_ANSI | FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_COMMON);
      if(h != INVALID_HANDLE)
         break;
      Sleep(5);
     }
   if(h == INVALID_HANDLE)
      return YM_READ_LOCKED;
   int cnt = 0;
   string endLine = "";
   uint a = 1, b = 0;
   bool any = false;
   while(!FileIsEnding(h))
     {
      string s = YM_Trim(FileReadString(h));
      if(StringLen(s) == 0)
         continue;
      any = true;
      if(StringSubstr(s, 0, 4) == "END|")
        {
         endLine = s;
         break;
        }
      YM_HashAdd(a, b, s);
      ArrayResize(lines, cnt + 1, 256);
      lines[cnt] = s;
      cnt++;
     }
   FileClose(h);
   if(!any)
      return YM_READ_EMPTY;
   if(endLine == "")
     {
      ArrayResize(lines, 0);
      return YM_READ_CORRUPT;
     }
   string e[];
   if(StringSplit(endLine, '|', e) < 3)
     {
      ArrayResize(lines, 0);
      return YM_READ_CORRUPT;
     }
   uint chk = (b << 16) | a;
   if((int)StringToInteger(e[1]) != cnt || e[2] != (string)chk)
     {
      ArrayResize(lines, 0);
      return YM_READ_CORRUPT;
     }
   if(cnt == 0)
      return YM_READ_EMPTY;
   return YM_READ_OK;
  }

int YM_ParseHeader(const string line, const string type, string &parts[])
  {
   int n = StringSplit(line, '|', parts);
   if(n < 4 || parts[0] != "YMC")
      return -1;
   if((int)StringToInteger(parts[1]) != YM_PROTO_VERSION)
      return -2;
   if(parts[2] != type)
      return -3;
   return 0;
  }

//--- MT4 partial close: the remainder gets a NEW ticket whose comment is "from #<old ticket>"
bool YM_ParseFrom(const string cmt, int &t)
  {
   int p = StringFind(cmt, "from #");
   if(p < 0)
      return false;
   int len = StringLen(cmt);
   int v = 0, digits = 0;
   for(int i = p + 6; i < len; i++)
     {
      ushort d = StringGetCharacter(cmt, i);
      if(d < '0' || d > '9')
         break;
      v = v * 10 + (int)(d - '0');
      digits++;
     }
   if(digits == 0)
      return false;
   t = v;
   return true;
  }

//+------------------------------------------------------------------+
//| Order selection helpers (MT4 trade pool / history)               |
//+------------------------------------------------------------------+
//--- selects a still-open market order or pending order by ticket
bool SelOpen(const ulong ticket)
  {
   if(ticket == 0)
      return false;
   if(!OrderSelect((int)ticket, SELECT_BY_TICKET))
      return false;
   return (OrderCloseTime() == 0);
  }

//--- selects an order by ticket whether it is open or already in history
bool SelAny(const ulong ticket)
  {
   if(ticket == 0)
      return false;
   return OrderSelect((int)ticket, SELECT_BY_TICKET);
  }

//+------------------------------------------------------------------+
//| Tags (idempotency marker stored in order comment)                |
//+------------------------------------------------------------------+
string MakeTag(const int kind, const ulong id)
  {
   return "YM" + (kind == SRC_POS ? "P" : "O") + (string)id;
  }

bool ParseTag(const string cmt, int &kind, ulong &id)
  {
   int p = StringFind(cmt, "YM");
   if(p < 0)
      return false;
   int len = StringLen(cmt);
   if(len < p + 4)
      return false;
   ushort c = StringGetCharacter(cmt, p + 2);
   if(c == 'P')
      kind = SRC_POS;
   else
      if(c == 'O')
         kind = SRC_ORD;
      else
         return false;
   ulong v = 0;
   int digits = 0;
   for(int i = p + 3; i < len; i++)
     {
      ushort d = StringGetCharacter(cmt, i);
      if(d < '0' || d > '9')
         break;
      v = v * 10 + (ulong)(d - '0');
      digits++;
     }
   if(digits == 0)
      return false;
   id = v;
   return true;
  }

//+------------------------------------------------------------------+
//| Symbol / volume / price helpers (MarketInfo based)               |
//+------------------------------------------------------------------+
string MapSymbol(const string src)
  {
   string s = src;
   int lp = StringLen(InpSourceStripPrefix);
   int ls = StringLen(InpSourceStripSuffix);
   if(lp > 0 && StringFind(s, InpSourceStripPrefix) == 0)
      s = StringSubstr(s, lp);
   if(ls > 0 && StringLen(s) >= ls && StringSubstr(s, StringLen(s) - ls) == InpSourceStripSuffix)
      s = StringSubstr(s, 0, StringLen(s) - ls);
   return InpSymbolPrefix + s + InpSymbolSuffix;
  }

bool PrepareSymbol(const string sym, string &why)
  {
   if(!SymbolSelect(sym, true))
     {
      why = "symbol not available on Destination: " + sym;
      return false;
     }
   if(MarketInfo(sym, MODE_MINLOT) <= 0.0)
     {
      why = "invalid volume specification for " + sym;
      return false;
     }
   if(MarketInfo(sym, MODE_TRADEALLOWED) == 0.0)
     {
      why = "trading disabled / session closed for " + sym;
      return false;
     }
   return true;
  }

int VolDigits(const double step)
  {
   int d = 0;
   double s = step;
   while(d < 8 && MathAbs(s - MathRound(s)) > 1e-9)
     {
      s *= 10.0;
      d++;
     }
   return d;
  }

double NormVolume(const string sym, const double v, const bool raiseToMin)
  {
   double step = MarketInfo(sym, MODE_LOTSTEP);
   double vmin = MarketInfo(sym, MODE_MINLOT);
   if(step <= 0.0)
      step = vmin;
   if(step <= 0.0 || vmin <= 0.0 || v <= 0.0)
      return 0.0;
   double r = MathRound(v / step) * step;
   r = NormalizeDouble(r, VolDigits(step));
   if(r < vmin - 1e-9)
     {
      if(raiseToMin)
         return vmin;
      return 0.0;
     }
   return r;
  }

double DesiredRawVol(const double srcVol, const double srcVolInit)
  {
   if(InpFixedLot > 0.0)
     {
      double ratio = (srcVolInit > 0.0) ? srcVol / srcVolInit : 1.0;
      return InpFixedLot * ratio;
     }
   return srcVol * InpLotMultiplier;
  }

double SymPoint(const string sym)
  {
   double p = MarketInfo(sym, MODE_POINT);
   return (p > 0.0) ? p : 0.00001;
  }

double TickSize(const string sym)
  {
   double t = MarketInfo(sym, MODE_TICKSIZE);
   return (t > 0.0) ? t : SymPoint(sym);
  }

double SymBid(const string sym)
  {
   return MarketInfo(sym, MODE_BID);
  }

double SymAsk(const string sym)
  {
   return MarketInfo(sym, MODE_ASK);
  }

double NormPrice(const string sym, const double price)
  {
   if(price <= 0.0)
      return 0.0;
   double ts = TickSize(sym);
   int dg = (int)MarketInfo(sym, MODE_DIGITS);
   return NormalizeDouble(MathRound(price / ts) * ts, dg);
  }

bool PriceEq(const string sym, const double a, const double b)
  {
   return (MathAbs(a - b) < TickSize(sym) * 0.5);
  }

//--- stops-level validation for a market position
bool PositionStopsOk(const string sym, const int ptype, const double sl, const double tp, string &why)
  {
   double pt  = SymPoint(sym);
   double lvl = MarketInfo(sym, MODE_STOPLEVEL) * pt;
   double bid = SymBid(sym);
   double ask = SymAsk(sym);
   double h   = pt * 0.5;
   if(bid <= 0.0 || ask <= 0.0)
     {
      why = "no quote for " + sym;
      return false;
     }
   if(ptype == OP_BUY)
     {
      if(sl > 0.0 && !(bid - sl >= lvl - h))
        {
         why = "SL violates stops level";
         return false;
        }
      if(tp > 0.0 && !(tp - bid >= lvl - h))
        {
         why = "TP violates stops level";
         return false;
        }
     }
   else
     {
      if(sl > 0.0 && !(sl - ask >= lvl - h))
        {
         why = "SL violates stops level";
         return false;
        }
      if(tp > 0.0 && !(ask - tp >= lvl - h))
        {
         why = "TP violates stops level";
         return false;
        }
     }
   return true;
  }

//--- freeze-level check for modifying existing SL/TP of a position
bool PositionFrozen(const string sym, const int ptype, const double oldSL, const double oldTP)
  {
   double pt = SymPoint(sym);
   double fr = MarketInfo(sym, MODE_FREEZELEVEL) * pt;
   if(fr <= 0.0)
      return false;
   double bid = SymBid(sym);
   double ask = SymAsk(sym);
   if(ptype == OP_BUY)
     {
      if(oldTP > 0.0 && oldTP - bid <= fr)
         return true;
      if(oldSL > 0.0 && bid - oldSL <= fr)
         return true;
     }
   else
     {
      if(oldTP > 0.0 && ask - oldTP <= fr)
         return true;
      if(oldSL > 0.0 && oldSL - ask <= fr)
         return true;
     }
   return false;
  }

bool IsBuyOrderType(const int otype)
  {
   return (otype == OP_BUYLIMIT || otype == OP_BUYSTOP || otype == 6);
  }

bool PendingPriceOk(const string sym, const int otype, const double price, string &why)
  {
   double pt  = SymPoint(sym);
   double lvl = MarketInfo(sym, MODE_STOPLEVEL) * pt;
   double bid = SymBid(sym);
   double ask = SymAsk(sym);
   double h   = pt * 0.5;
   bool ok = false;
   if(bid <= 0.0 || ask <= 0.0)
     {
      why = "no quote for " + sym;
      return false;
     }
   switch(otype)
     {
      case OP_BUYLIMIT:
         ok = (ask - price >= lvl - h);
         break;
      case OP_SELLLIMIT:
         ok = (price - bid >= lvl - h);
         break;
      case OP_BUYSTOP:
         ok = (price - ask >= lvl - h);
         break;
      case OP_SELLSTOP:
         ok = (bid - price >= lvl - h);
         break;
      default:
         ok = false;
         break;
     }
   if(!ok)
      why = "pending price violates stops level / market side";
   return ok;
  }

bool PendingStopsOk(const string sym, const int otype, const double price, const double sl, const double tp)
  {
   double pt  = SymPoint(sym);
   double lvl = MarketInfo(sym, MODE_STOPLEVEL) * pt;
   double h   = pt * 0.5;
   if(IsBuyOrderType(otype))
     {
      if(sl > 0.0 && !(price - sl >= lvl - h))
         return false;
      if(tp > 0.0 && !(tp - price >= lvl - h))
         return false;
     }
   else
     {
      if(sl > 0.0 && !(sl - price >= lvl - h))
         return false;
      if(tp > 0.0 && !(price - tp >= lvl - h))
         return false;
     }
   return true;
  }

//--- freeze check for an existing pending order (modify / delete). Order must be selected.
bool PendingFrozenSelected()
  {
   string sym = OrderSymbol();
   double fr = MarketInfo(sym, MODE_FREEZELEVEL) * SymPoint(sym);
   if(fr <= 0.0)
      return false;
   int otype = OrderType();
   double price = OrderOpenPrice();
   double ref = IsBuyOrderType(otype) ? SymAsk(sym) : SymBid(sym);
   return (MathAbs(ref - price) <= fr);
  }

//--- translate the Source expiration into an MT4 expiration (server time, 0 = none)
datetime ExpirationFor(const int srcType, const long srcExpGmt)
  {
   if((srcType == YM_TIME_SPECIFIED || srcType == YM_TIME_SPECIFIED_DAY) && srcExpGmt > 0)
      return (datetime)(srcExpGmt + YM_ServerOffsetSec());
   if(srcType == YM_TIME_DAY)
      return (datetime)(((long)TimeCurrent() / 86400 + 1) * 86400);
   return 0;
  }

//+------------------------------------------------------------------+
//| Trade error classification (MT4 error codes)                     |
//+------------------------------------------------------------------+
string ErrText(const int e)
  {
   switch(e)
     {
      case 0:    return "no error";
      case 1:    return "no error, result unchanged";
      case 2:    return "common error";
      case 3:    return "invalid trade parameters";
      case 4:    return "trade server busy";
      case 6:    return "no connection with trade server";
      case 8:    return "too frequent requests";
      case 64:   return "account disabled";
      case 65:   return "invalid account";
      case 128:  return "trade timeout";
      case 129:  return "invalid price";
      case 130:  return "invalid stops";
      case 131:  return "invalid trade volume";
      case 132:  return "market is closed";
      case 133:  return "trade is disabled";
      case 134:  return "not enough money";
      case 135:  return "price changed";
      case 136:  return "off quotes";
      case 137:  return "broker is busy";
      case 138:  return "requote";
      case 139:  return "order is locked";
      case 140:  return "long positions only allowed";
      case 141:  return "too many requests";
      case 145:  return "modification denied, order too close to market";
      case 146:  return "trade context is busy";
      case 147:  return "expirations are denied by broker";
      case 148:  return "too many open and pending orders";
      case 149:  return "hedging is prohibited";
      case 150:  return "prohibited by FIFO rule";
      case 4106: return "unknown symbol";
      case 4107: return "invalid price parameter";
      case 4108: return "invalid ticket";
      case 4109: return "trade not allowed (enable AutoTrading / Allow live trading)";
      case 4110: return "longs are not allowed in the EA properties";
      case 4111: return "shorts are not allowed in the EA properties";
     }
   return "";
  }

bool IsTransientErr(const int e)
  {
   switch(e)
     {
      case 4:
      case 6:
      case 8:
      case 128:
      case 129:
      case 130:
      case 132:
      case 135:
      case 136:
      case 137:
      case 138:
      case 139:
      case 141:
      case 145:
      case 146:
      case 4109:
         return true;
     }
   return false;
  }

//--- outcome unknown: the request may have been executed -> keep write-ahead intent
bool IsUncertainErr(const int e)
  {
   return (e == 128 || e == 6 || e == 0);
  }

int ClassifyErr(const int e, string &err)
  {
   err = ErrText(e) + " (" + IntegerToString(e) + ")";
   return IsTransientErr(e) ? EX_RETRY : EX_FAIL;
  }

//--- the MT4 trade context is single-threaded: wait briefly for it and make sure trading is allowed
bool WaitTradeReady(string &err)
  {
   for(int k = 0; k < 40; k++)
     {
      if(!IsTradeContextBusy())
         break;
      Sleep(50);
     }
   if(IsTradeContextBusy())
     {
      err = "trade context busy";
      return false;
     }
   if(!IsConnected())
     {
      err = "no connection with trade server";
      return false;
     }
   if(!IsTradeAllowed())
     {
      err = "trading not allowed (enable AutoTrading / 'Allow live trading', or login is investor/read-only)";
      return false;
     }
   return true;
  }

//+------------------------------------------------------------------+
//| Mapping helpers                                                  |
//+------------------------------------------------------------------+
int FindRow(const int srcKind, const ulong srcId)
  {
   int n = ArraySize(g_map);
   for(int i = 0; i < n; i++)
      if(g_map[i].srcKind == srcKind && g_map[i].srcId == srcId)
         return i;
   return -1;
  }

int AddRow(const int srcKind, const ulong srcId, const int dstKind, const ulong dstTicket,
           const double volInit, const double volRef, const string dstSymbol)
  {
   int n = ArraySize(g_map);
   ArrayResize(g_map, n + 1);
   g_map[n].srcKind    = srcKind;
   g_map[n].srcId      = srcId;
   g_map[n].dstKind    = dstKind;
   g_map[n].dstTicket  = dstTicket;
   g_map[n].srcVolInit = volInit;
   g_map[n].srcVolRef  = volRef;
   g_map[n].createdGmt = (long)TimeGMT();
   g_map[n].dstSymbol  = dstSymbol;
   g_map[n].missSince  = 0;
   g_mapDirty = true;
   return n;
  }

void RemoveRowAt(const int idx)
  {
   int n = ArraySize(g_map);
   if(idx < 0 || idx >= n)
      return;
   for(int i = idx + 1; i < n; i++)
      g_map[i - 1] = g_map[i];
   ArrayResize(g_map, n - 1);
   g_mapDirty = true;
  }

bool IsMappedTicket(const ulong t)
  {
   int n = ArraySize(g_map);
   for(int i = 0; i < n; i++)
      if(g_map[i].dstTicket == t && t != 0)
         return true;
   return false;
  }

//--- a Destination ticket changed (partial close creates a new ticket): move the mapping row
void ReplaceDestTicket(const ulong oldT, const ulong newT)
  {
   int n = ArraySize(g_map);
   for(int i = 0; i < n; i++)
      if(g_map[i].dstTicket == oldT)
        {
         g_map[i].dstTicket = newT;
         g_map[i].missSince = 0;
         g_mapDirty = true;
        }
  }

double LiveVolume(const int srcKind, const ulong srcId)
  {
   double v = 0.0;
   int n = ArraySize(g_map);
   for(int i = 0; i < n; i++)
     {
      if(g_map[i].srcKind != srcKind || g_map[i].srcId != srcId)
         continue;
      if(g_map[i].dstKind != DST_POS || g_map[i].dstTicket == 0)
         continue;
      if(SelOpen(g_map[i].dstTicket) && OrderType() <= OP_SELL)
         v += OrderLots();
     }
   return v;
  }

void SetVolRef(const int srcKind, const ulong srcId, const double ref)
  {
   int n = ArraySize(g_map);
   for(int i = 0; i < n; i++)
      if(g_map[i].srcKind == srcKind && g_map[i].srcId == srcId)
        {
         g_map[i].srcVolRef = ref;
         g_mapDirty = true;
        }
  }

int FindIntent(const int kind, const ulong id)
  {
   int n = ArraySize(g_intents);
   for(int i = 0; i < n; i++)
      if(g_intents[i].srcKind == kind && g_intents[i].srcId == id)
         return i;
   return -1;
  }

void RemoveIntentAt(const int idx)
  {
   int n = ArraySize(g_intents);
   if(idx < 0 || idx >= n)
      return;
   for(int i = idx + 1; i < n; i++)
      g_intents[i - 1] = g_intents[i];
   ArrayResize(g_intents, n - 1);
   g_mapDirty = true;
  }

void RemoveIntent(const int kind, const ulong id)
  {
   int i = FindIntent(kind, id);
   if(i >= 0)
      RemoveIntentAt(i);
  }

void AddIntent(const int kind, const ulong id, const string sym, const int type, const double vol)
  {
   if(FindIntent(kind, id) >= 0)
      return;
   int n = ArraySize(g_intents);
   ArrayResize(g_intents, n + 1);
   g_intents[n].srcKind   = kind;
   g_intents[n].srcId     = id;
   g_intents[n].srvTime   = (long)TimeCurrent();
   g_intents[n].dstSymbol = sym;
   g_intents[n].type      = type;
   g_intents[n].vol       = vol;
   g_mapDirty = true;
  }

int GetEvState(const ulong seq)
  {
   int n = ArraySize(g_evSt);
   for(int i = n - 1; i >= 0; i--)
      if(g_evSt[i].seq == seq)
         return i;
   ArrayResize(g_evSt, n + 1);
   g_evSt[n].seq        = seq;
   g_evSt[n].status     = EV_PENDING;
   g_evSt[n].tries      = 0;
   g_evSt[n].nextTryMsc = 0;
   return n;
  }

//--- retry/backoff for reconciliation operations
int BackoffFind(const string key)
  {
   int n = ArraySize(g_bo);
   for(int i = 0; i < n; i++)
      if(g_bo[i].key == key)
         return i;
   return -1;
  }

bool BackoffReady(const string key)
  {
   int i = BackoffFind(key);
   if(i < 0)
      return true;
   return (NowMs() >= g_bo[i].nextMsc);
  }

void BackoffUpdate(const string key, const int res, const string err)
  {
   int i = BackoffFind(key);
   if(res == EX_OK)
     {
      if(i >= 0)
        {
         int n = ArraySize(g_bo);
         for(int k = i + 1; k < n; k++)
            g_bo[k - 1] = g_bo[k];
         ArrayResize(g_bo, n - 1);
        }
      return;
     }
   if(res == EX_WAIT)
      return;
   if(i < 0)
     {
      i = ArraySize(g_bo);
      ArrayResize(g_bo, i + 1);
      g_bo[i].key = key;
      g_bo[i].tries = 0;
      g_bo[i].nextMsc = 0;
     }
   g_bo[i].tries++;
   long now = NowMs();
   if(g_bo[i].tries >= InpMaxRetry)
     {
      g_bo[i].nextMsc = now + 60000;
      g_bo[i].tries = 0;
      RecordFail("reconcile " + key + " gave up for 60s: " + err);
     }
   else
     {
      g_bo[i].nextMsc = now + InpRetryIntervalMs;
      YM_Log("reconcile " + key + " attempt " + IntegerToString(g_bo[i].tries) + "/" + IntegerToString(InpMaxRetry) + " failed: " + err);
     }
  }

//+------------------------------------------------------------------+
//| Mapping persistence (mapping.dat, written by Destination only)   |
//+------------------------------------------------------------------+
bool SaveMapping()
  {
   //--- prune event-state ledger: keep everything above ack and the last 20 below
   int ne = ArraySize(g_evSt);
   SEvState keep[];
   int below = 0;
   for(int i = ne - 1; i >= 0; i--)
      if(g_evSt[i].seq <= g_ackSeq)
         below++;
   int skip = below - 20;
   for(int i = 0; i < ne; i++)
     {
      if(g_evSt[i].seq <= g_ackSeq && skip > 0)
        {
         skip--;
         continue;
        }
      int m = ArraySize(keep);
      ArrayResize(keep, m + 1);
      keep[m] = g_evSt[i];
     }
   ArrayResize(g_evSt, ArraySize(keep));
   for(int i = 0; i < ArraySize(keep); i++)
      g_evSt[i] = keep[i];

   int nm = ArraySize(g_map);
   int ni = ArraySize(g_intents);
   ne = ArraySize(g_evSt);
   string lines[];
   ArrayResize(lines, 1 + nm + ni + ne);
   lines[0] = "YMC|" + IntegerToString(YM_PROTO_VERSION) + "|MAPPING|" + (string)(long)TimeGMT() + "|" + (string)g_login + "|" +
              (string)g_mapSrcLogin + "|" + (string)g_ackSeq + "|" + IntegerToString(g_okOps) + "|" + IntegerToString(g_failOps) + "|" +
              g_session + "|2";
   int k = 1;
   for(int i = 0; i < nm; i++)
     {
      lines[k] = "M|" + IntegerToString(g_map[i].srcKind) + "|" + (string)g_map[i].srcId + "|" + IntegerToString(g_map[i].dstKind) + "|" +
                 (string)g_map[i].dstTicket + "|" + YM_D(g_map[i].srcVolInit) + "|" + YM_D(g_map[i].srcVolRef) + "|" +
                 (string)g_map[i].createdGmt + "|" + YM_Clean(g_map[i].dstSymbol);
      k++;
     }
   for(int i = 0; i < ni; i++)
     {
      lines[k] = "I|" + IntegerToString(g_intents[i].srcKind) + "|" + (string)g_intents[i].srcId + "|" + (string)g_intents[i].srvTime + "|" +
                 YM_Clean(g_intents[i].dstSymbol) + "|" + IntegerToString(g_intents[i].type) + "|" + YM_D(g_intents[i].vol);
      k++;
     }
   for(int i = 0; i < ne; i++)
     {
      lines[k] = "E|" + (string)g_evSt[i].seq + "|" + IntegerToString(g_evSt[i].status) + "|" + IntegerToString(g_evSt[i].tries);
      k++;
     }
   if(!YM_WriteFileAtomic("mapping.dat", lines, k))
     {
      g_lastErr = "SaveMapping failed: " + g_lastErr;
      return false;
     }
   g_mapDirty = false;
   return true;
  }

void LoadMapping()
  {
   string ln[];
   string p[];
   int rc = YM_ReadFileLines("mapping.dat", ln);
   if(rc != YM_READ_OK)
     {
      if(rc != YM_READ_MISSING)
         Print("[DST] mapping.dat unusable (", YM_ReadText(rc), "): starting with empty mapping, will rebuild from live positions/orders");
      g_mapFresh = true;
      return;
     }
   int hr = YM_ParseHeader(ln[0], "MAPPING", p);
   if(hr != 0 || ArraySize(p) < 11)
     {
      Print("[DST] mapping.dat header invalid / format version mismatch (code ", hr, "): starting with empty mapping");
      g_mapFresh = true;
      return;
     }
   if(StringToInteger(p[4]) != g_login)
     {
      Print("[DST] mapping.dat belongs to Destination account ", p[4], " (this is ", g_login, "): ignored");
      g_mapFresh = true;
      return;
     }
   g_mapSrcLogin = StringToInteger(p[5]);
   g_ackSeq      = YM_PU(p[6]);
   g_okOps       = (int)StringToInteger(p[7]);
   g_failOps     = (int)StringToInteger(p[8]);
   int n = ArraySize(ln);
   for(int i = 1; i < n; i++)
     {
      string r[];
      int c = StringSplit(ln[i], '|', r);
      if(c >= 9 && r[0] == "M")
        {
         int idx = AddRow((int)StringToInteger(r[1]), YM_PU(r[2]), (int)StringToInteger(r[3]), YM_PU(r[4]),
                          YM_PD(r[5]), YM_PD(r[6]), r[8]);
         g_map[idx].createdGmt = StringToInteger(r[7]);
        }
      else
         if(c >= 7 && r[0] == "I")
           {
            int m = ArraySize(g_intents);
            ArrayResize(g_intents, m + 1);
            g_intents[m].srcKind   = (int)StringToInteger(r[1]);
            g_intents[m].srcId     = YM_PU(r[2]);
            g_intents[m].srvTime   = StringToInteger(r[3]);
            g_intents[m].dstSymbol = r[4];
            g_intents[m].type      = (int)StringToInteger(r[5]);
            g_intents[m].vol       = YM_PD(r[6]);
           }
         else
            if(c >= 4 && r[0] == "E")
              {
               int m = ArraySize(g_evSt);
               ArrayResize(g_evSt, m + 1);
               g_evSt[m].seq        = YM_PU(r[1]);
               int st               = (int)StringToInteger(r[2]);
               g_evSt[m].status     = (st == EV_PROCESSING) ? EV_PENDING : st;
               g_evSt[m].tries      = (int)StringToInteger(r[3]);
               g_evSt[m].nextTryMsc = 0;
              }
     }
   g_mapDirty = false;
   g_mapFresh = false;
   Print("[DST] mapping restored: ", ArraySize(g_map), " row(s), ", ArraySize(g_intents), " open intent(s), ack=", g_ackSeq);
  }

//+------------------------------------------------------------------+
//| Live-destination lookups (idempotency / recovery)                |
//+------------------------------------------------------------------+
bool FindDestByTag(const int srcKind, const ulong srcId, int &dKind, ulong &dTicket)
  {
   int n = OrdersTotal();
   for(int i = 0; i < n; i++)
     {
      if(!OrderSelect(i, SELECT_BY_POS, MODE_TRADES))
         continue;
      if(OrderMagicNumber() != InpCopyMagicNumber)
         continue;
      int k = 0;
      ulong id = 0;
      if(!ParseTag(OrderComment(), k, id))
         continue;
      if(k == srcKind && id == srcId)
        {
         dKind = (OrderType() <= OP_SELL) ? DST_POS : DST_ORD;
         dTicket = (ulong)OrderTicket();
         return true;
        }
     }
   return false;
  }

bool FindUnmappedPositionByTag(const int srcKind, const ulong srcId, ulong &dTicket)
  {
   int n = OrdersTotal();
   for(int i = 0; i < n; i++)
     {
      if(!OrderSelect(i, SELECT_BY_POS, MODE_TRADES))
         continue;
      if(OrderType() > OP_SELL)
         continue;
      if(OrderMagicNumber() != InpCopyMagicNumber)
         continue;
      int k = 0;
      ulong id = 0;
      if(!ParseTag(OrderComment(), k, id))
         continue;
      ulong t = (ulong)OrderTicket();
      if(k == srcKind && id == srcId && !IsMappedTicket(t))
        {
         dTicket = t;
         return true;
        }
     }
   return false;
  }

//--- partial close on MT4 creates a new ticket: find the open remainder of 'oldTicket' (comment "from #old")
int FindRemainderTicket(const int oldTicket)
  {
   int n = OrdersTotal();
   for(int i = 0; i < n; i++)
     {
      if(!OrderSelect(i, SELECT_BY_POS, MODE_TRADES))
         continue;
      if(OrderType() > OP_SELL)
         continue;
      if(OrderMagicNumber() != InpCopyMagicNumber)
         continue;
      int t = 0;
      if(YM_ParseFrom(OrderComment(), t) && t == oldTicket)
         return OrderTicket();
     }
   return 0;
  }

//--- rebuild mapping rows from live Destination positions/orders carrying our tag
void RebuildMappingFromDest()
  {
   int added = 0;
   int n = OrdersTotal();
   for(int i = 0; i < n; i++)
     {
      if(!OrderSelect(i, SELECT_BY_POS, MODE_TRADES))
         continue;
      if(OrderMagicNumber() != InpCopyMagicNumber)
         continue;
      int k = 0;
      ulong id = 0;
      if(!ParseTag(OrderComment(), k, id))
         continue;
      ulong t = (ulong)OrderTicket();
      if(IsMappedTicket(t))
         continue;
      AddRow(k, id, (OrderType() <= OP_SELL) ? DST_POS : DST_ORD, t, 0.0, 0.0, OrderSymbol());
      added++;
     }
   if(added > 0)
     {
      g_mapFresh = false;
      Print("[DST] recovery: ", added, " live Destination position/order(s) re-adopted into mapping by tag");
     }
  }

//--- was an order with this tag already created (and finished) recently? looks into account history
bool IntentInHistory(const int srcKind, const ulong srcId, const long srvTime)
  {
   int total = OrdersHistoryTotal();
   int checked = 0;
   for(int i = total - 1; i >= 0 && checked < 500; i--)
     {
      checked++;
      if(!OrderSelect(i, SELECT_BY_POS, MODE_HISTORY))
         continue;
      if(OrderMagicNumber() != InpCopyMagicNumber)
         continue;
      if((long)OrderOpenTime() < srvTime - 120)
         continue;
      if(srcKind == SRC_POS && OrderType() > OP_SELL)
         continue;
      int k = 0;
      ulong id = 0;
      if(ParseTag(OrderComment(), k, id) && k == srcKind && id == srcId)
         return true;
     }
   return false;
  }

//--- crash recovery for write-ahead intents. returns 1 if the operation is found (handled), 0 otherwise
int RecoverIntent(const int idx)
  {
   if(idx < 0 || idx >= ArraySize(g_intents))
      return 0;
   SIntent it = g_intents[idx];
   int dk = 0;
   ulong dt = 0;
   if(FindDestByTag(it.srcKind, it.srcId, dk, dt))
     {
      if(!IsMappedTicket(dt))
         AddRow(it.srcKind, it.srcId, dk, dt, 0.0, 0.0, it.dstSymbol);
      RemoveIntentAt(idx);
      Print("[DST] recovery: intent for ", MakeTag(it.srcKind, it.srcId), " found live on Destination (ticket ", dt, ") - not re-sent");
      return 1;
     }
   if(IntentInHistory(it.srcKind, it.srcId, it.srvTime))
     {
      if(FindRow(it.srcKind, it.srcId) < 0)
         AddRow(it.srcKind, it.srcId, (it.srcKind == SRC_POS ? DST_POS : DST_ORD), 0, 0.0, 0.0, it.dstSymbol);
      RemoveIntentAt(idx);
      Print("[DST] recovery: intent for ", MakeTag(it.srcKind, it.srcId), " already executed and finished in history - will not be repeated");
      return 1;
     }
   RemoveIntentAt(idx);
   return 0;
  }

void RecoverAllIntents()
  {
   for(int i = ArraySize(g_intents) - 1; i >= 0; i--)
      RecoverIntent(i);
  }

//+------------------------------------------------------------------+
//| Reading Source files                                             |
//+------------------------------------------------------------------+
bool ReadSnapshotFile()
  {
   string ln[];
   string h[];
   int rc = YM_ReadFileLines("snapshot.dat", ln);
   if(rc != YM_READ_OK)
     {
      g_snapErr = "snapshot.dat " + YM_ReadText(rc);
      return false;
     }
   int hr = YM_ParseHeader(ln[0], "SNAPSHOT", h);
   if(hr != 0 || ArraySize(h) < 9)
     {
      g_snapErr = (hr == -2) ? "snapshot.dat format version mismatch" : "snapshot.dat invalid header";
      return false;
     }
   SSnapPos tPos[];
   SSnapOrd tOrd[];
   int n = ArraySize(ln);
   for(int i = 1; i < n; i++)
     {
      string r[];
      int c = StringSplit(ln[i], '|', r);
      if(c >= 12 && r[0] == "P")
        {
         int m = ArraySize(tPos);
         ArrayResize(tPos, m + 1);
         tPos[m].ident     = YM_PU(r[1]);
         tPos[m].ticket    = YM_PU(r[2]);
         tPos[m].symbol    = r[3];
         tPos[m].type      = (int)StringToInteger(r[4]);
         tPos[m].volume    = YM_PD(r[5]);
         tPos[m].priceOpen = YM_PD(r[6]);
         tPos[m].sl        = YM_PD(r[7]);
         tPos[m].tp        = YM_PD(r[8]);
         tPos[m].magic     = StringToInteger(r[9]);
         tPos[m].timeMsc   = StringToInteger(r[10]);
         tPos[m].origOrder = YM_PU(r[11]);
        }
      else
         if(c >= 13 && r[0] == "O")
           {
            int m = ArraySize(tOrd);
            ArrayResize(tOrd, m + 1);
            tOrd[m].ticket    = YM_PU(r[1]);
            tOrd[m].symbol    = r[2];
            tOrd[m].type      = (int)StringToInteger(r[3]);
            tOrd[m].volume    = YM_PD(r[4]);
            tOrd[m].price     = YM_PD(r[5]);
            tOrd[m].stopLimit = YM_PD(r[6]);
            tOrd[m].sl        = YM_PD(r[7]);
            tOrd[m].tp        = YM_PD(r[8]);
            tOrd[m].magic     = StringToInteger(r[9]);
            tOrd[m].timeSetup = StringToInteger(r[10]);
            tOrd[m].expType   = (int)StringToInteger(r[11]);
            tOrd[m].expGmt    = StringToInteger(r[12]);
           }
         else
           {
            g_snapErr = "snapshot.dat contains an unreadable row";
            return false;
           }
     }
   int np = ArraySize(tPos);
   ArrayResize(g_sPos, np);
   for(int i = 0; i < np; i++)
      g_sPos[i] = tPos[i];
   int no = ArraySize(tOrd);
   ArrayResize(g_sOrd, no);
   for(int i = 0; i < no; i++)
      g_sOrd[i] = tOrd[i];
   g_snapSeq     = YM_PU(h[3]);
   g_snapGmt     = StringToInteger(h[4]);
   g_snapLogin   = StringToInteger(h[5]);
   g_snapLastSeq = YM_PU(h[6]);
   g_snapServer  = h[8];
   g_snapValid   = true;
   g_snapErr     = "";
   return true;
  }

bool ReadEventsFile()
  {
   string ln[];
   string h[];
   int rc = YM_ReadFileLines("events.dat", ln);
   if(rc != YM_READ_OK)
     {
      g_evErr = "events.dat " + YM_ReadText(rc);
      return false;
     }
   int hr = YM_ParseHeader(ln[0], "EVENTS", h);
   if(hr != 0 || ArraySize(h) < 7)
     {
      g_evErr = (hr == -2) ? "events.dat format version mismatch" : "events.dat invalid header";
      return false;
     }
   SEvent tmp[];
   int n = ArraySize(ln);
   ulong prev = 0;
   for(int i = 1; i < n; i++)
     {
      string p[];
      int c = StringSplit(ln[i], '|', p);
      if(c < 17 || p[0] != "V")
        {
         g_evErr = "events.dat contains an unreadable row";
         return false;
        }
      int m = ArraySize(tmp);
      ArrayResize(tmp, m + 1);
      tmp[m].seq     = YM_PU(p[1]);
      tmp[m].gmt     = StringToInteger(p[2]);
      tmp[m].type    = p[3];
      tmp[m].id      = YM_PU(p[4]);
      tmp[m].id2     = YM_PU(p[5]);
      tmp[m].symbol  = p[6];
      tmp[m].otype   = (int)StringToInteger(p[7]);
      tmp[m].vol     = YM_PD(p[8]);
      tmp[m].vol2    = YM_PD(p[9]);
      tmp[m].price   = YM_PD(p[10]);
      tmp[m].price2  = YM_PD(p[11]);
      tmp[m].sl      = YM_PD(p[12]);
      tmp[m].tp      = YM_PD(p[13]);
      tmp[m].magic   = StringToInteger(p[14]);
      tmp[m].expType = (int)StringToInteger(p[15]);
      tmp[m].expGmt  = StringToInteger(p[16]);
      if(tmp[m].seq == 0 || tmp[m].seq <= prev)
        {
         g_evErr = "events.dat sequence not strictly increasing";
         return false;
        }
      prev = tmp[m].seq;
     }
   int ne = ArraySize(tmp);
   ArrayResize(g_events, ne);
   for(int i = 0; i < ne; i++)
      g_events[i] = tmp[i];
   g_evHead  = YM_PU(h[3]);
   g_evValid = true;
   g_evErr   = "";
   return true;
  }

void ReadSource()
  {
   long nowGmt = (long)TimeGMT();
   long nowMs = NowMs();
   string ln[];
   string p[];
   int rc = YM_ReadFileLines("status.dat", ln);
   bool statusOk = false;
   if(rc == YM_READ_OK)
     {
      int hr = YM_ParseHeader(ln[0], "STATUS", p);
      if(hr == 0 && ArraySize(p) > 11)
        {
         statusOk     = true;
         g_srcHb      = StringToInteger(p[3]);
         g_srcState   = p[4];
         g_srcLogin   = StringToInteger(p[5]);
         g_srcHead    = YM_PU(p[8]);
         g_srcSnapSeq = YM_PU(p[9]);
        }
      else
         g_srcMsg = (hr == -2) ? "status.dat format version mismatch" : "status.dat invalid header";
     }
   else
      g_srcMsg = "status.dat " + YM_ReadText(rc);
   g_srcStatusOk = statusOk;

   if(statusOk)
     {
      long age = nowGmt - g_srcHb;
      g_srcOnline = (age <= InpSourceTimeoutSec && g_srcState != "STOPPED");
      g_srcReliable = (g_srcOnline && g_srcState == "RUNNING");
      if(g_srcState == "STOPPED")
         g_srcMsg = "Source EA stopped (no instructions will be inferred)";
      else
         if(age > InpSourceTimeoutSec)
            g_srcMsg = "Source OFFLINE - heartbeat " + (string)age + "s old (positions are NOT closed)";
         else
            if(g_srcState != "RUNNING")
               g_srcMsg = "Source " + g_srcState + " (data not trusted, nothing is closed)";
            else
               g_srcMsg = "ONLINE (heartbeat " + (string)age + "s ago)";
     }
   else
     {
      g_srcOnline = false;
      g_srcReliable = false;
     }

   bool blind = false;
   if(!statusOk && nowMs - g_lastBlindMs >= 2000)
     {
      blind = true;
      g_lastBlindMs = nowMs;
     }
   if(nowMs - g_lastBadReadMs < 1000)
      return;
   bool needSnap = statusOk ? (g_srcSnapSeq != g_snapSeq || !g_snapValid) : blind;
   bool needEv   = statusOk ? (g_srcHead != g_evHead || !g_evValid) : blind;
   bool ok = true;
   if(needSnap)
      ok = ReadSnapshotFile();
   if(ok && (needEv || (needSnap && g_evHead < g_snapLastSeq)))
      ok = ReadEventsFile();
   else
      if(!ok && needEv)
         ok = ReadEventsFile();
   if(!ok)
     {
      g_lastBadReadMs = nowMs;
      if(g_snapErr != "" || g_evErr != "")
         YM_Log("source read problem: " + g_snapErr + " " + g_evErr + " (previous data kept, no action inferred)");
     }
  }

//+------------------------------------------------------------------+
//| Snapshot lookups                                                 |
//+------------------------------------------------------------------+
bool PassMagic(const long m)
  {
   return (InpSourceMagicFilter == 0 || m == InpSourceMagicFilter);
  }

int FindSnapPos(const ulong ident)
  {
   int n = ArraySize(g_sPos);
   for(int i = 0; i < n; i++)
      if(g_sPos[i].ident == ident)
         return i;
   return -1;
  }

int FindSnapPosByOrigin(const ulong orderId)
  {
   int n = ArraySize(g_sPos);
   for(int i = 0; i < n; i++)
      if(g_sPos[i].origOrder == orderId)
         return i;
   return -1;
  }

int FindSnapOrd(const ulong ticket)
  {
   int n = ArraySize(g_sOrd);
   for(int i = 0; i < n; i++)
      if(g_sOrd[i].ticket == ticket)
         return i;
   return -1;
  }

bool EventObsolete(const int kind, const ulong seq, const ulong id)
  {
   if(!g_snapValid || g_snapLastSeq < seq)
      return false;
   if(kind == SRC_POS)
      return (FindSnapPos(id) < 0);
   return (FindSnapOrd(id) < 0);
  }

//+------------------------------------------------------------------+
//| Trade primitives (MT4)                                           |
//+------------------------------------------------------------------+
int ClosePositionTicket(const ulong ticket, string &err)
  {
   if(!SelOpen(ticket) || OrderType() > OP_SELL)
      return EX_OK;
   string sym = OrderSymbol();
   int ty = OrderType();
   double lots = OrderLots();
   if(!WaitTradeReady(err))
     {
      err = "close " + (string)ticket + ": " + err;
      return EX_RETRY;
     }
   double price = (ty == OP_BUY) ? SymBid(sym) : SymAsk(sym);
   ResetLastError();
   if(OrderClose((int)ticket, lots, price, InpMaxSlippagePoints, clrNONE))
     {
      g_okOps++;
      YM_Log("closed Destination position " + (string)ticket + " " + sym);
      return EX_OK;
     }
   int e = GetLastError();
   if(e == 4108)
      return EX_OK;
   int res = ClassifyErr(e, err);
   err = "close " + (string)ticket + ": " + err;
   return res;
  }

int ClosePartialTicket(const ulong ticket, const double vol, string &err)
  {
   if(!SelOpen(ticket) || OrderType() > OP_SELL)
      return EX_OK;
   string sym = OrderSymbol();
   int ty = OrderType();
   if(!WaitTradeReady(err))
     {
      err = "partial close " + (string)ticket + ": " + err;
      return EX_RETRY;
     }
   double price = (ty == OP_BUY) ? SymBid(sym) : SymAsk(sym);
   ResetLastError();
   if(OrderClose((int)ticket, vol, price, InpMaxSlippagePoints, clrNONE))
     {
      g_okOps++;
      YM_Log("partial close " + DoubleToString(vol, 2) + " of Destination position " + (string)ticket);
      //--- the remainder lives under a NEW ticket: keep the mapping row pointing at it
      for(int k = 0; k < 10; k++)
        {
         int nt = FindRemainderTicket((int)ticket);
         if(nt > 0)
           {
            ReplaceDestTicket(ticket, (ulong)nt);
            YM_Log("partial close remainder: ticket " + (string)ticket + " -> " + IntegerToString(nt));
            break;
           }
         Sleep(50);
        }
      return EX_OK;
     }
   int e = GetLastError();
   int res = ClassifyErr(e, err);
   err = "partial close " + (string)ticket + ": " + err;
   return res;
  }

//--- modify SL/TP of a Destination position with full validation
int ModifyPositionSLTP(const ulong ticket, const double wantSL, const double wantTP, string &err)
  {
   if(!SelOpen(ticket) || OrderType() > OP_SELL)
      return EX_OK;
   string sym = OrderSymbol();
   int ptype = OrderType();
   double curSL = OrderStopLoss();
   double curTP = OrderTakeProfit();
   double openPx = OrderOpenPrice();
   double sl = InpCopySL ? NormPrice(sym, wantSL) : curSL;
   double tp = InpCopyTP ? NormPrice(sym, wantTP) : curTP;
   if(PriceEq(sym, sl, curSL) && PriceEq(sym, tp, curTP))
      return EX_OK;
   string why = "";
   if(!PositionStopsOk(sym, ptype, (PriceEq(sym, sl, curSL) ? 0.0 : sl), (PriceEq(sym, tp, curTP) ? 0.0 : tp), why))
     {
      err = "modify " + (string)ticket + ": " + why;
      return EX_RETRY;
     }
   if(PositionFrozen(sym, ptype, curSL, curTP))
     {
      err = "modify " + (string)ticket + ": inside freeze level";
      return EX_RETRY;
     }
   if(!WaitTradeReady(err))
     {
      err = "modify " + (string)ticket + ": " + err;
      return EX_RETRY;
     }
   ResetLastError();
   if(OrderModify((int)ticket, openPx, sl, tp, 0, clrNONE))
     {
      g_okOps++;
      YM_Log("modified SL/TP of Destination position " + (string)ticket + " SL=" + DoubleToString(sl, 5) + " TP=" + DoubleToString(tp, 5));
      return EX_OK;
     }
   int e = GetLastError();
   if(e == 1)
      return EX_OK;
   int res = ClassifyErr(e, err);
   err = "modify " + (string)ticket + ": " + err;
   return res;
  }

int DeleteDestPending(const ulong ticket, string &err)
  {
   if(!SelOpen(ticket) || OrderType() <= OP_SELL)
      return EX_OK;
   if(PendingFrozenSelected())
     {
      err = "delete pending " + (string)ticket + ": inside freeze level";
      return EX_RETRY;
     }
   if(!WaitTradeReady(err))
     {
      err = "delete pending " + (string)ticket + ": " + err;
      return EX_RETRY;
     }
   ResetLastError();
   if(OrderDelete((int)ticket, clrNONE))
     {
      g_okOps++;
      YM_Log("deleted Destination pending order " + (string)ticket);
      return EX_OK;
     }
   int e = GetLastError();
   if(e == 4108)
      return EX_OK;
   int res = ClassifyErr(e, err);
   err = "delete pending " + (string)ticket + ": " + err;
   return res;
  }

//+------------------------------------------------------------------+
//| Market position copy (HEDGING)                                   |
//+------------------------------------------------------------------+
//--- sends one or more market orders (chunks of at most MODE_MAXLOT) and records mapping rows
int SendMarket(const ulong ident, const string sym, const int ptype, const double volume, const double sl, const double tp,
               const double srcVolInit, const double srcVolRef, const bool withIntent, string &err)
  {
   double vmax = MarketInfo(sym, MODE_MAXLOT);
   double vmin = MarketInfo(sym, MODE_MINLOT);
   if(vmax <= 0.0)
      vmax = volume;
   double remaining = volume;
   int chunks = 0;
   string tag = MakeTag(SRC_POS, ident);
   while(remaining >= vmin - 1e-9)
     {
      double chunk = NormVolume(sym, MathMin(remaining, vmax), false);
      if(chunk <= 0.0)
         break;
      if(withIntent && chunks == 0)
        {
         AddIntent(SRC_POS, ident, sym, ptype, volume);
         if(!SaveMapping())
           {
            err = "cannot persist write-ahead intent: " + g_lastErr;
            RemoveIntent(SRC_POS, ident);
            return EX_RETRY;
           }
        }
      if(!WaitTradeReady(err))
        {
         err = "open " + tag + " " + sym + ": " + err;
         if(chunks == 0)
           {
            if(withIntent)
               RemoveIntent(SRC_POS, ident);
            return EX_RETRY;
           }
         SaveMapping();
         return EX_FAIL;
        }
      double s2 = sl;
      double t2 = tp;
      double price = (ptype == OP_BUY) ? SymAsk(sym) : SymBid(sym);
      ResetLastError();
      int tk = OrderSend(sym, ptype, chunk, price, InpMaxSlippagePoints, s2, t2, tag, InpCopyMagicNumber, 0, clrNONE);
      int e = (tk < 0) ? GetLastError() : 0;
      if(tk < 0 && e == 130 && (s2 > 0.0 || t2 > 0.0))
        {
         //--- ECN / market-execution brokers refuse SL/TP in the open request: open plain, reconciliation adds SL/TP
         Print("[DST] NOTE ", tag, ": broker rejects SL/TP on open - opening without SL/TP, they are applied right after");
         price = (ptype == OP_BUY) ? SymAsk(sym) : SymBid(sym);
         ResetLastError();
         tk = OrderSend(sym, ptype, chunk, price, InpMaxSlippagePoints, 0.0, 0.0, tag, InpCopyMagicNumber, 0, clrNONE);
         e = (tk < 0) ? GetLastError() : 0;
        }
      if(tk > 0)
        {
         AddRow(SRC_POS, ident, DST_POS, (ulong)tk, srcVolInit, srcVolRef, sym);
         g_okOps++;
         YM_Log("opened " + (ptype == OP_BUY ? "BUY " : "SELL ") + DoubleToString(chunk, 2) + " " + sym +
                " tag=" + tag + " dest ticket=" + IntegerToString(tk));
         remaining -= chunk;
         chunks++;
         continue;
        }
      int res = ClassifyErr(e, err);
      err = "open " + tag + " " + sym + ": " + err;
      if(!IsUncertainErr(e) && chunks == 0)
         RemoveIntent(SRC_POS, ident);
      if(chunks > 0)
        {
         SaveMapping();
         return EX_FAIL;
        }
      return res;
     }
   if(withIntent)
      RemoveIntent(SRC_POS, ident);
   if(!SaveMapping())
      YM_Log("warning: mapping not saved yet (" + g_lastErr + "), will retry");
   return EX_OK;
  }

int OpenCopyPosition(const ulong ident, const ulong origOrder, const string srcSym, const int ptype,
                     const double srcVol, const double sl, const double tp, string &err)
  {
   int dk = 0;
   ulong dt = 0;
   string sym = MapSymbol(srcSym);
   //--- idempotency 1: mapping row
   if(FindRow(SRC_POS, ident) >= 0)
      return EX_OK;
   //--- idempotency 2: live Destination position/order carrying our tag
   if(FindDestByTag(SRC_POS, ident, dk, dt))
     {
      AddRow(SRC_POS, ident, dk, dt, srcVol, srcVol, sym);
      YM_Log("idempotent: " + MakeTag(SRC_POS, ident) + " already exists on Destination (ticket " + (string)dt + ") - not re-opened");
      return EX_OK;
     }
   //--- idempotency 3: uncertain previous attempt (write-ahead intent)
   int ii = FindIntent(SRC_POS, ident);
   if(ii >= 0 && RecoverIntent(ii) == 1)
      return EX_OK;

   if(ptype != OP_BUY && ptype != OP_SELL)
     {
      err = "invalid position type from Source";
      return EX_FAIL;
     }
   if(!PrepareSymbol(sym, err))
      return EX_FAIL;
   double vol = NormVolume(sym, DesiredRawVol(srcVol, srcVol), false);
   if(vol <= 0.0)
     {
      Print("[DST] SKIP ", MakeTag(SRC_POS, ident), ": scaled volume below broker minimum on ", sym, " (source ", DoubleToString(srcVol, 2), ")");
      AddRow(SRC_POS, ident, DST_POS, 0, srcVol, srcVol, sym);
      return EX_OK;
     }
   if(SymAsk(sym) <= 0.0 || SymBid(sym) <= 0.0)
     {
      err = "no quote for " + sym;
      return EX_RETRY;
     }
   if(InpMaxSpreadPoints > 0)
     {
      double sp = MarketInfo(sym, MODE_SPREAD);
      if(sp > InpMaxSpreadPoints)
        {
         err = "spread " + IntegerToString((int)sp) + " > max " + IntegerToString(InpMaxSpreadPoints) + " on " + sym;
         return EX_RETRY;
        }
     }
   double sl2 = InpCopySL ? NormPrice(sym, sl) : 0.0;
   double tp2 = InpCopyTP ? NormPrice(sym, tp) : 0.0;
   string why = "";
   if((sl2 > 0.0 || tp2 > 0.0) && !PositionStopsOk(sym, ptype, sl2, tp2, why))
     {
      Print("[DST] NOTE ", MakeTag(SRC_POS, ident), ": ", why, " - opening without SL/TP, reconciliation will apply them when allowed");
      sl2 = 0.0;
      tp2 = 0.0;
     }
   return SendMarket(ident, sym, ptype, vol, sl2, tp2, srcVol, srcVol, true, err);
  }

//--- close every Destination position mapped to a Source position and drop the rows
int CloseRowsFor(const ulong srcId, string &err)
  {
   for(int i = ArraySize(g_map) - 1; i >= 0; i--)
     {
      if(g_map[i].srcKind != SRC_POS || g_map[i].srcId != srcId)
         continue;
      if(g_map[i].dstKind == DST_POS && g_map[i].dstTicket > 0)
        {
         int res = ClosePositionTicket(g_map[i].dstTicket, err);
         if(res != EX_OK)
            return res;
        }
      RemoveRowAt(i);
     }
   return EX_OK;
  }

//--- reduce mapped Destination volume by 'amount'
int ReduceVolume(const ulong srcId, const double amount, string &err)
  {
   double left = amount;
   for(int i = ArraySize(g_map) - 1; i >= 0 && left > 1e-9; i--)
     {
      if(g_map[i].srcKind != SRC_POS || g_map[i].srcId != srcId)
         continue;
      if(g_map[i].dstKind != DST_POS || g_map[i].dstTicket == 0)
         continue;
      ulong tk = g_map[i].dstTicket;
      if(!SelOpen(tk) || OrderType() > OP_SELL)
         continue;
      string sym = OrderSymbol();
      double v = OrderLots();
      double step = MarketInfo(sym, MODE_LOTSTEP);
      double vmin = MarketInfo(sym, MODE_MINLOT);
      if(step <= 0.0)
         step = vmin;
      double take = MathMin(v, left);
      if(take >= v - 1e-9)
        {
         // whole chunk goes away; another chunk (>= minimum) stays because target >= minimum volume
         int r1 = ClosePositionTicket(tk, err);
         if(r1 != EX_OK)
            return r1;
         left -= v;
         RemoveRowAt(i);
         continue;
        }
      double cv = MathFloor(take / step + 1e-9) * step;
      if(v - cv < vmin - 1e-9)
         cv = MathFloor((v - vmin) / step + 1e-9) * step;
      cv = NormalizeDouble(cv, VolDigits(step));
      if(cv < vmin - 1e-9)
         continue;
      int r2 = ClosePartialTicket(tk, cv, err);
      if(r2 != EX_OK)
         return r2;
      left -= cv;
     }
   return EX_OK;
  }

//--- keep Destination volume consistent with the Source volume (partial close / volume change)
int SyncVolume(const ulong srcId, const double srcVol, string &err)
  {
   int first = FindRow(SRC_POS, srcId);
   if(first < 0)
      return EX_OK;
   if(g_map[first].dstKind != DST_POS || g_map[first].dstTicket == 0)
      return EX_OK;
   if(g_map[first].srcVolInit <= 0.0)
     {
      for(int i = 0; i < ArraySize(g_map); i++)
         if(g_map[i].srcKind == SRC_POS && g_map[i].srcId == srcId)
           {
            g_map[i].srcVolInit = srcVol;
            g_map[i].srcVolRef = srcVol;
           }
      g_mapDirty = true;
      return EX_OK;
     }
   double ref = g_map[first].srcVolRef;
   if(MathAbs(srcVol - ref) < 1e-8)
      return EX_OK;
   string sym = g_map[first].dstSymbol;
   double live = LiveVolume(SRC_POS, srcId);
   double target = NormVolume(sym, DesiredRawVol(srcVol, g_map[first].srcVolInit), true);
   if(srcVol < ref)
     {
      if(!InpCopyPartialClose)
        {
         YM_Log("partial close of " + (string)srcId + " ignored (InpCopyPartialClose=false)");
         SetVolRef(SRC_POS, srcId, srcVol);
         return EX_OK;
        }
      if(live > target + 1e-9)
        {
         int res = ReduceVolume(srcId, live - target, err);
         if(res != EX_OK)
            return res;
        }
      SetVolRef(SRC_POS, srcId, srcVol);
      return EX_OK;
     }
   //--- Source volume increased (e.g. MT5 netting Source adding to a position)
   if(target > live + 1e-9)
     {
      double add = NormVolume(sym, target - live, false);
      if(add > 0.0)
        {
         ulong tk = 0;
         int ptype = OP_BUY;
         double curSL = 0.0, curTP = 0.0;
         for(int i = 0; i < ArraySize(g_map); i++)
            if(g_map[i].srcKind == SRC_POS && g_map[i].srcId == srcId && g_map[i].dstTicket > 0 && SelOpen(g_map[i].dstTicket) && OrderType() <= OP_SELL)
              {
               tk = g_map[i].dstTicket;
               ptype = OrderType();
               curSL = OrderStopLoss();
               curTP = OrderTakeProfit();
               break;
              }
         if(tk == 0)
            return EX_OK;
         if(InpMaxSpreadPoints > 0 && MarketInfo(sym, MODE_SPREAD) > InpMaxSpreadPoints)
           {
            err = "spread too high for volume increase on " + sym;
            return EX_RETRY;
           }
         string why = "";
         double s2 = curSL, t2 = curTP;
         if(!PositionStopsOk(sym, ptype, s2, t2, why))
           {
            s2 = 0.0;
            t2 = 0.0;
           }
         int res = SendMarket(srcId, sym, ptype, add, s2, t2, g_map[first].srcVolInit, srcVol, false, err);
         if(res != EX_OK)
            return res;
        }
     }
   SetVolRef(SRC_POS, srcId, srcVol);
   return EX_OK;
  }

int SyncSLTP(const ulong srcId, const double sl, const double tp, string &err)
  {
   if(!InpCopySL && !InpCopyTP)
      return EX_OK;
   int worst = EX_OK;
   for(int i = 0; i < ArraySize(g_map); i++)
     {
      if(g_map[i].srcKind != SRC_POS || g_map[i].srcId != srcId)
         continue;
      if(g_map[i].dstKind != DST_POS || g_map[i].dstTicket == 0)
         continue;
      int res = ModifyPositionSLTP(g_map[i].dstTicket, sl, tp, err);
      if(res != EX_OK)
         worst = res;
     }
   return worst;
  }

int SyncPositionState(const ulong srcId, const double srcVol, const double sl, const double tp, string &err)
  {
   int r1 = SyncVolume(srcId, srcVol, err);
   int r2 = SyncSLTP(srcId, sl, tp, err);
   if(r1 != EX_OK)
      return r1;
   return r2;
  }

//+------------------------------------------------------------------+
//| Pending orders                                                   |
//+------------------------------------------------------------------+
int OpenCopyPending(const ulong ticket, const string srcSym, const int otype, const double srcVol, const double price,
                    const double sl, const double tp, const int expType, const long expGmt, string &err)
  {
   string sym = MapSymbol(srcSym);
   int dk = 0;
   ulong dt = 0;
   if(FindRow(SRC_ORD, ticket) >= 0)
      return EX_OK;
   if(FindDestByTag(SRC_ORD, ticket, dk, dt))
     {
      AddRow(SRC_ORD, ticket, dk, dt, srcVol, srcVol, sym);
      YM_Log("idempotent: " + MakeTag(SRC_ORD, ticket) + " already exists on Destination (ticket " + (string)dt + ") - not re-created");
      return EX_OK;
     }
   int ii = FindIntent(SRC_ORD, ticket);
   if(ii >= 0 && RecoverIntent(ii) == 1)
      return EX_OK;

   if(otype < OP_BUYLIMIT || otype > OP_SELLSTOP)
     {
      Print("[DST] SKIP pending ", MakeTag(SRC_ORD, ticket), ": order type ", otype, " (stop-limit) does not exist on MT4");
      AddRow(SRC_ORD, ticket, DST_ORD, 0, srcVol, srcVol, sym);
      return EX_OK;
     }
   if(!PrepareSymbol(sym, err))
      return EX_FAIL;
   double vol = NormVolume(sym, DesiredRawVol(srcVol, srcVol), false);
   if(vol <= 0.0)
     {
      Print("[DST] SKIP pending ", MakeTag(SRC_ORD, ticket), ": scaled volume below broker minimum on ", sym);
      AddRow(SRC_ORD, ticket, DST_ORD, 0, srcVol, srcVol, sym);
      return EX_OK;
     }
   double vmax = MarketInfo(sym, MODE_MAXLOT);
   if(vmax > 0.0 && vol > vmax)
     {
      Print("[DST] NOTE pending ", MakeTag(SRC_ORD, ticket), ": volume clamped to broker maximum ", DoubleToString(vmax, 2));
      vol = vmax;
     }
   double px = NormPrice(sym, price);
   string why = "";
   if(!PendingPriceOk(sym, otype, px, why))
     {
      err = "pending " + MakeTag(SRC_ORD, ticket) + ": " + why;
      return EX_RETRY;
     }
   double sl2 = InpCopySL ? NormPrice(sym, sl) : 0.0;
   double tp2 = InpCopyTP ? NormPrice(sym, tp) : 0.0;
   if((sl2 > 0.0 || tp2 > 0.0) && !PendingStopsOk(sym, otype, px, sl2, tp2))
     {
      Print("[DST] NOTE pending ", MakeTag(SRC_ORD, ticket), ": SL/TP violate stops level - placed without SL/TP");
      sl2 = 0.0;
      tp2 = 0.0;
     }
   datetime expTime = ExpirationFor(expType, expGmt);
   if(expTime > 0 && expTime <= TimeCurrent() + 60)
     {
      Print("[DST] SKIP pending ", MakeTag(SRC_ORD, ticket), ": expiration already reached");
      AddRow(SRC_ORD, ticket, DST_ORD, 0, srcVol, srcVol, sym);
      return EX_OK;
     }
   string tag = MakeTag(SRC_ORD, ticket);

   AddIntent(SRC_ORD, ticket, sym, otype, vol);
   if(!SaveMapping())
     {
      err = "cannot persist write-ahead intent: " + g_lastErr;
      RemoveIntent(SRC_ORD, ticket);
      return EX_RETRY;
     }
   if(!WaitTradeReady(err))
     {
      err = "pending " + tag + " " + sym + ": " + err;
      RemoveIntent(SRC_ORD, ticket);
      return EX_RETRY;
     }
   ResetLastError();
   int tk = OrderSend(sym, otype, vol, px, InpMaxSlippagePoints, sl2, tp2, tag, InpCopyMagicNumber, expTime, clrNONE);
   int e = (tk < 0) ? GetLastError() : 0;
   if(tk < 0 && e == 147 && expTime > 0)
     {
      ResetLastError();
      tk = OrderSend(sym, otype, vol, px, InpMaxSlippagePoints, sl2, tp2, tag, InpCopyMagicNumber, 0, clrNONE);
      e = (tk < 0) ? GetLastError() : 0;
     }
   if(tk < 0 && e == 130 && (sl2 > 0.0 || tp2 > 0.0))
     {
      ResetLastError();
      tk = OrderSend(sym, otype, vol, px, InpMaxSlippagePoints, 0.0, 0.0, tag, InpCopyMagicNumber, expTime, clrNONE);
      e = (tk < 0) ? GetLastError() : 0;
     }
   if(tk > 0)
     {
      AddRow(SRC_ORD, ticket, DST_ORD, (ulong)tk, srcVol, srcVol, sym);
      RemoveIntent(SRC_ORD, ticket);
      g_okOps++;
      YM_Log("placed pending " + sym + " vol=" + DoubleToString(vol, 2) + " price=" + DoubleToString(px, 5) + " tag=" + tag + " dest order=" + IntegerToString(tk));
      SaveMapping();
      return EX_OK;
     }
   int res = ClassifyErr(e, err);
   err = "pending " + tag + " " + sym + ": " + err;
   if(!IsUncertainErr(e))
      RemoveIntent(SRC_ORD, ticket);
   return res;
  }

int SyncPendingOrder(const int ri, const double price, const double sl, const double tp,
                     const int expType, const long expGmt, string &err)
  {
   if(ri < 0 || ri >= ArraySize(g_map))
      return EX_OK;
   if(g_map[ri].dstKind != DST_ORD || g_map[ri].dstTicket == 0)
      return EX_OK;
   ulong tk = g_map[ri].dstTicket;
   if(!SelOpen(tk) || OrderType() <= OP_SELL)
      return EX_OK;
   string sym = OrderSymbol();
   int otype = OrderType();
   double curP = OrderOpenPrice();
   double curSL = OrderStopLoss();
   double curTP = OrderTakeProfit();
   datetime curE = OrderExpiration();

   double px = NormPrice(sym, price);
   double sl2 = InpCopySL ? NormPrice(sym, sl) : curSL;
   double tp2 = InpCopyTP ? NormPrice(sym, tp) : curTP;
   datetime expTime = ExpirationFor(expType, expGmt);

   bool same = PriceEq(sym, px, curP) && PriceEq(sym, sl2, curSL) && PriceEq(sym, tp2, curTP);
   if(same && expType != YM_TIME_DAY)
      same = (expTime == curE);
   if(same)
      return EX_OK;
   if(PendingFrozenSelected())
     {
      err = "modify pending " + (string)tk + ": inside freeze level";
      return EX_RETRY;
     }
   string why = "";
   if(!PriceEq(sym, px, curP) && !PendingPriceOk(sym, otype, px, why))
     {
      err = "modify pending " + (string)tk + ": " + why;
      return EX_RETRY;
     }
   if((sl2 > 0.0 || tp2 > 0.0) && !PendingStopsOk(sym, otype, px, sl2, tp2))
     {
      err = "modify pending " + (string)tk + ": SL/TP violate stops level";
      return EX_RETRY;
     }
   if(!WaitTradeReady(err))
     {
      err = "modify pending " + (string)tk + ": " + err;
      return EX_RETRY;
     }
   ResetLastError();
   if(OrderModify((int)tk, px, sl2, tp2, expTime, clrNONE))
     {
      g_okOps++;
      YM_Log("modified Destination pending order " + (string)tk + " price=" + DoubleToString(px, 5));
      return EX_OK;
     }
   int e = GetLastError();
   if(e == 1)
      return EX_OK;
   int res = ClassifyErr(e, err);
   err = "modify pending " + (string)tk + ": " + err;
   return res;
  }

//--- verify / convert one mapping row against the live Destination (no row removal here)
void RefreshOneRow(const int i)
  {
   if(i < 0 || i >= ArraySize(g_map))
      return;
   if(g_map[i].dstTicket == 0)
      return;
   long nowGmt = (long)TimeGMT();
   ulong t = g_map[i].dstTicket;
   if(SelAny(t))
     {
      int ty = OrderType();
      bool isOpen = (OrderCloseTime() == 0);
      if(isOpen)
        {
         g_map[i].missSince = 0;
         if(g_map[i].dstKind == DST_ORD && ty <= OP_SELL)
           {
            //--- MT4 keeps the ticket when a pending order triggers: it simply became a market position
            g_map[i].dstKind = DST_POS;
            g_mapDirty = true;
            YM_Log("pending " + (string)t + " filled on Destination -> now a position (same ticket)");
           }
         return;
        }
      if(ty <= OP_SELL)
        {
         //--- closed: either fully, or partially (remainder has a new ticket "from #t")
         int nt = FindRemainderTicket((int)t);
         if(nt > 0)
           {
            g_map[i].dstKind = DST_POS;
            g_map[i].dstTicket = (ulong)nt;
            g_map[i].missSince = 0;
            g_mapDirty = true;
            YM_Log("Destination ticket " + (string)t + " was partially closed -> remainder " + IntegerToString(nt));
            return;
           }
         Print("[DST] Destination position ", t, " (", MakeTag(g_map[i].srcKind, g_map[i].srcId), ") was closed independently (SL/TP/manual/stop-out) - will NOT be re-opened");
        }
      //--- (a closed pending order was deleted/expired) -> tombstone so it is not recreated
      g_map[i].dstKind = DST_POS;
      g_map[i].dstTicket = 0;
      g_map[i].missSince = 0;
      g_mapDirty = true;
      return;
     }
   //--- ticket not found anywhere (history may be limited): wait before concluding
   if(g_map[i].missSince == 0)
      g_map[i].missSince = nowGmt;
   if(nowGmt - g_map[i].missSince < 30)
      return;
   Print("[DST] Destination ticket ", t, " not found in trade pool or history - treated as closed, will NOT be re-opened");
   g_map[i].dstKind = DST_POS;
   g_map[i].dstTicket = 0;
   g_map[i].missSince = 0;
   g_mapDirty = true;
  }

void RefreshMapping()
  {
   for(int i = 0; i < ArraySize(g_map); i++)
      RefreshOneRow(i);
  }

//--- source order was filled: link the order row to the position row (or drop a still-waiting Destination pending)
int LinkOrderToPosition(const ulong orderId, const ulong posId, string &err)
  {
   if(orderId == 0)
      return EX_OK;
   int ri = FindRow(SRC_ORD, orderId);
   if(ri < 0)
      return EX_OK;
   RefreshOneRow(ri);
   if(g_map[ri].dstKind == DST_ORD && g_map[ri].dstTicket > 0)
     {
      ulong dtk = g_map[ri].dstTicket;
      if(SelOpen(dtk) && OrderType() > OP_SELL)
        {
         YM_Log("Source order " + (string)orderId + " filled; Destination pending still waiting -> removing it, position follows at market");
         int res = DeleteDestPending(dtk, err);
         if(res != EX_OK)
            return res;
         RemoveRowAt(ri);
         return EX_OK;
        }
      err = "waiting for Destination pending " + (string)dtk + " state to resolve";
      return EX_WAIT;
     }
   //--- Destination pending already filled (live position) or tombstone
   if(posId == 0 || FindRow(SRC_POS, posId) >= 0)
     {
      RemoveRowAt(ri);
      return EX_OK;
     }
   g_map[ri].srcKind = SRC_POS;
   g_map[ri].srcId = posId;
   g_mapDirty = true;
   YM_Log("order row " + (string)orderId + " converted to position row " + (string)posId);
   return EX_OK;
  }

//--- remove the Destination counterpart of a vanished/cancelled Source order
int RemoveOrderCopy(const int ri, string &err)
  {
   if(ri < 0 || ri >= ArraySize(g_map))
      return EX_OK;
   if(g_map[ri].dstTicket > 0)
     {
      if(g_map[ri].dstKind == DST_ORD)
        {
         int res = DeleteDestPending(g_map[ri].dstTicket, err);
         if(res != EX_OK)
            return res;
        }
      else
         if(g_map[ri].dstKind == DST_POS)
           {
            if(InpReconcileClose)
              {
               Print("[DST] Source pending ", g_map[ri].srcId, " was cancelled but Destination copy already filled -> closing position ", g_map[ri].dstTicket);
               int res = ClosePositionTicket(g_map[ri].dstTicket, err);
               if(res != EX_OK)
                  return res;
              }
           }
     }
   RemoveRowAt(ri);
   return EX_OK;
  }

//+------------------------------------------------------------------+
//| Event handlers                                                   |
//+------------------------------------------------------------------+
int ExecPosOpen(SEvent &ev, string &err)
  {
   if(!InpCopyMarketPositions || !PassMagic(ev.magic))
      return EX_OK;
   if(FindRow(SRC_POS, ev.id) >= 0)
      return EX_OK;
   if(EventObsolete(SRC_POS, ev.seq, ev.id))
     {
      YM_Log("event " + (string)ev.seq + " POS_OPEN " + (string)ev.id + " is obsolete (position no longer on Source) - skipped");
      return EX_OK;
     }
   int res = LinkOrderToPosition(ev.id2, ev.id, err);
   if(res != EX_OK)
      return res;
   if(FindRow(SRC_POS, ev.id) >= 0)
      return EX_OK;
   return OpenCopyPosition(ev.id, ev.id2, ev.symbol, ev.otype, ev.vol, ev.sl, ev.tp, err);
  }

int ExecPosClose(SEvent &ev, string &err)
  {
   if(!InpCopyMarketPositions || !PassMagic(ev.magic))
      return EX_OK;
   int res = LinkOrderToPosition(ev.id2, ev.id, err);
   if(res != EX_OK)
      return res;
   return CloseRowsFor(ev.id, err);
  }

int ExecPosVolume(SEvent &ev, string &err)
  {
   if(!InpCopyMarketPositions || !PassMagic(ev.magic))
      return EX_OK;
   if(FindRow(SRC_POS, ev.id) < 0)
      return EX_OK;
   return SyncVolume(ev.id, ev.vol, err);
  }

int ExecPosModify(SEvent &ev, string &err)
  {
   if(!InpCopyMarketPositions || !PassMagic(ev.magic))
      return EX_OK;
   if(FindRow(SRC_POS, ev.id) < 0)
      return EX_OK;
   return SyncSLTP(ev.id, ev.sl, ev.tp, err);
  }

int ExecOrdOpen(SEvent &ev, string &err)
  {
   if(!InpCopyPendingOrders || !PassMagic(ev.magic))
      return EX_OK;
   if(FindRow(SRC_ORD, ev.id) >= 0)
      return EX_OK;
   if(EventObsolete(SRC_ORD, ev.seq, ev.id))
     {
      YM_Log("event " + (string)ev.seq + " ORD_OPEN " + (string)ev.id + " is obsolete (order no longer on Source) - skipped");
      return EX_OK;
     }
   return OpenCopyPending(ev.id, ev.symbol, ev.otype, ev.vol, ev.price, ev.sl, ev.tp, ev.expType, ev.expGmt, err);
  }

int ExecOrdModify(SEvent &ev, string &err)
  {
   if(!InpCopyPendingOrders || !PassMagic(ev.magic))
      return EX_OK;
   int ri = FindRow(SRC_ORD, ev.id);
   if(ri < 0)
      return OpenCopyPending(ev.id, ev.symbol, ev.otype, ev.vol, ev.price, ev.sl, ev.tp, ev.expType, ev.expGmt, err);
   RefreshOneRow(ri);
   return SyncPendingOrder(ri, ev.price, ev.sl, ev.tp, ev.expType, ev.expGmt, err);
  }

int ExecOrdDelete(SEvent &ev, string &err)
  {
   if(!InpCopyPendingOrders || !PassMagic(ev.magic))
      return EX_OK;
   int ri = FindRow(SRC_ORD, ev.id);
   if(ri < 0)
      return EX_OK;
   RefreshOneRow(ri);
   return RemoveOrderCopy(ri, err);
  }

int ExecOrdFilled(SEvent &ev, string &err)
  {
   if(!InpCopyPendingOrders || !PassMagic(ev.magic))
      return EX_OK;
   ulong posId = (ev.id2 > 0) ? ev.id2 : ev.id;
   return LinkOrderToPosition(ev.id, posId, err);
  }

int ExecuteEvent(SEvent &ev, string &err)
  {
   if(ev.type == "POS_OPEN")
      return ExecPosOpen(ev, err);
   if(ev.type == "POS_CLOSE")
      return ExecPosClose(ev, err);
   if(ev.type == "POS_PARTIAL" || ev.type == "POS_VOLUME")
      return ExecPosVolume(ev, err);
   if(ev.type == "POS_MODIFY")
      return ExecPosModify(ev, err);
   if(ev.type == "ORD_OPEN")
      return ExecOrdOpen(ev, err);
   if(ev.type == "ORD_MODIFY")
      return ExecOrdModify(ev, err);
   if(ev.type == "ORD_DELETE")
      return ExecOrdDelete(ev, err);
   if(ev.type == "ORD_FILLED")
      return ExecOrdFilled(ev, err);
   Print("[DST] unknown event type '", ev.type, "' (seq ", ev.seq, ") - skipped for forward compatibility");
   return EX_OK;
  }

void ProcessEvents()
  {
   int n = ArraySize(g_events);
   for(int i = 0; i < n; i++)
     {
      if(g_events[i].seq <= g_ackSeq)
         continue;
      if(g_lastSeqSeen > 0 && g_events[i].seq != g_lastSeqSeen + 1 && g_events[i].seq > g_lastSeqSeen)
         Print("[DST] NOTE: event sequence gap (", g_lastSeqSeen, " -> ", g_events[i].seq, "): snapshot reconciliation will repair any missed change");
      int si = GetEvState(g_events[i].seq);
      if(g_evSt[si].status == EV_SUCCESS || g_evSt[si].status == EV_FAILED)
        {
         g_ackSeq = g_events[i].seq;
         g_lastSeqSeen = g_events[i].seq;
         g_mapDirty = true;
         continue;
        }
      long nowMs = NowMs();
      if(nowMs < g_evSt[si].nextTryMsc)
         return;
      g_evSt[si].status = EV_PROCESSING;
      string err = "";
      int res = ExecuteEvent(g_events[i], err);
      si = GetEvState(g_events[i].seq);
      if(res == EX_OK)
        {
         g_evSt[si].status = EV_SUCCESS;
         g_ackSeq = g_events[i].seq;
         g_lastSeqSeen = g_events[i].seq;
         g_lastSync = TimeLocal();
         g_mapDirty = true;
         YM_Log("event " + (string)g_events[i].seq + " " + g_events[i].type + " id=" + (string)g_events[i].id + " -> SUCCESS");
         continue;
        }
      if(res == EX_WAIT)
        {
         g_evSt[si].status = EV_PENDING;
         return;
        }
      if(res == EX_RETRY)
        {
         g_evSt[si].tries++;
         if(g_evSt[si].tries < InpMaxRetry)
           {
            g_evSt[si].status = EV_PENDING;
            g_evSt[si].nextTryMsc = nowMs + InpRetryIntervalMs;
            YM_Log("event " + (string)g_events[i].seq + " " + g_events[i].type + " retry " + IntegerToString(g_evSt[si].tries) + "/" +
                   IntegerToString(InpMaxRetry) + ": " + err);
            g_mapDirty = true;
            return;
           }
        }
      //--- permanent failure or retries exhausted
      g_evSt[si].status = EV_FAILED;
      g_ackSeq = g_events[i].seq;
      g_lastSeqSeen = g_events[i].seq;
      g_mapDirty = true;
      RecordFail("event " + (string)g_events[i].seq + " " + g_events[i].type + " id=" + (string)g_events[i].id + " FAILED: " + err +
                 " (reconciliation will keep trying)");
     }
  }

//+------------------------------------------------------------------+
//| Reconciliation                                                   |
//+------------------------------------------------------------------+
bool NoPendingEventsUpTo(const ulong seq)
  {
   int n = ArraySize(g_events);
   for(int i = 0; i < n; i++)
      if(g_events[i].seq > g_ackSeq && g_events[i].seq <= seq)
         return false;
   return true;
  }

bool ReconcileAllowed(string &why)
  {
   if(!g_snapValid)
     {
      why = "no valid snapshot yet";
      return false;
     }
   if(!g_srcReliable)
     {
      why = "Source not online/reliable - reconciliation paused (nothing is closed)";
      return false;
     }
   if((long)TimeGMT() - g_snapGmt > InpSourceTimeoutSec)
     {
      why = "snapshot stale - reconciliation paused";
      return false;
     }
   if(!g_evValid || g_evHead < g_snapLastSeq)
     {
      why = "events file older than snapshot - waiting";
      return false;
     }
   if(!NoPendingEventsUpTo(g_snapLastSeq))
     {
      why = "events still being processed";
      return false;
     }
   return true;
  }

void ReconcilePositions()
  {
   if(!InpCopyMarketPositions)
      return;
   int n = ArraySize(g_sPos);
   for(int i = 0; i < n; i++)
     {
      if(!PassMagic(g_sPos[i].magic))
         continue;
      string key = "P" + (string)g_sPos[i].ident;
      if(!BackoffReady(key))
         continue;
      string err = "";
      int res = EX_OK;
      int ri = FindRow(SRC_POS, g_sPos[i].ident);
      if(ri < 0)
        {
         res = LinkOrderToPosition(g_sPos[i].origOrder, g_sPos[i].ident, err);
         if(res == EX_OK && FindRow(SRC_POS, g_sPos[i].ident) < 0)
            res = OpenCopyPosition(g_sPos[i].ident, g_sPos[i].origOrder, g_sPos[i].symbol, g_sPos[i].type,
                                   g_sPos[i].volume, g_sPos[i].sl, g_sPos[i].tp, err);
        }
      else
         res = SyncPositionState(g_sPos[i].ident, g_sPos[i].volume, g_sPos[i].sl, g_sPos[i].tp, err);
      BackoffUpdate(key, res, err);
     }
   //--- Destination copies whose Source position no longer exists (only with a fresh, valid snapshot)
   for(int r = ArraySize(g_map) - 1; r >= 0; r--)
     {
      if(r >= ArraySize(g_map))
         continue;
      if(g_map[r].srcKind != SRC_POS)
         continue;
      if(FindSnapPos(g_map[r].srcId) >= 0)
         continue;
      ulong sid = g_map[r].srcId;
      if(g_map[r].dstTicket == 0)
        {
         RemoveRowAt(r);
         continue;
        }
      if(!InpReconcileClose)
         continue;
      string key = "C" + (string)sid;
      if(!BackoffReady(key))
         continue;
      string err = "";
      Print("[DST] reconcile: Source position ", sid, " is gone -> closing Destination copy");
      int res = CloseRowsFor(sid, err);
      BackoffUpdate(key, res, err);
     }
  }

void ReconcileOrders()
  {
   if(!InpCopyPendingOrders)
      return;
   int n = ArraySize(g_sOrd);
   for(int i = 0; i < n; i++)
     {
      if(!PassMagic(g_sOrd[i].magic))
         continue;
      string key = "O" + (string)g_sOrd[i].ticket;
      if(!BackoffReady(key))
         continue;
      string err = "";
      int res = EX_OK;
      int ri = FindRow(SRC_ORD, g_sOrd[i].ticket);
      if(ri < 0)
         res = OpenCopyPending(g_sOrd[i].ticket, g_sOrd[i].symbol, g_sOrd[i].type, g_sOrd[i].volume, g_sOrd[i].price,
                               g_sOrd[i].sl, g_sOrd[i].tp, g_sOrd[i].expType, g_sOrd[i].expGmt, err);
      else
        {
         RefreshOneRow(ri);
         res = SyncPendingOrder(ri, g_sOrd[i].price, g_sOrd[i].sl, g_sOrd[i].tp, g_sOrd[i].expType, g_sOrd[i].expGmt, err);
        }
      BackoffUpdate(key, res, err);
     }
   //--- rows of orders that no longer exist on Source
   for(int r = ArraySize(g_map) - 1; r >= 0; r--)
     {
      if(r >= ArraySize(g_map))
         continue;
      if(g_map[r].srcKind != SRC_ORD)
         continue;
      if(FindSnapOrd(g_map[r].srcId) >= 0)
         continue;
      ulong oid = g_map[r].srcId;
      string key = "R" + (string)oid;
      if(!BackoffReady(key))
         continue;
      string err = "";
      int res = EX_OK;
      int pi = FindSnapPosByOrigin(oid);
      if(pi >= 0)
         res = LinkOrderToPosition(oid, g_sPos[pi].ident, err);
      else
        {
         RefreshOneRow(r);
         res = RemoveOrderCopy(r, err);
        }
      BackoffUpdate(key, res, err);
     }
  }

//--- fresh start with InpSyncExistingOnStart=false: ignore everything that already exists on Source
void ApplyBaseline()
  {
   if(!g_needBaseline || !g_snapValid || !g_evValid || g_evHead < g_snapLastSeq)
      return;
   int np = ArraySize(g_sPos);
   for(int i = 0; i < np; i++)
      if(FindRow(SRC_POS, g_sPos[i].ident) < 0)
         AddRow(SRC_POS, g_sPos[i].ident, DST_POS, 0, g_sPos[i].volume, g_sPos[i].volume, MapSymbol(g_sPos[i].symbol));
   int no = ArraySize(g_sOrd);
   for(int i = 0; i < no; i++)
      if(FindRow(SRC_ORD, g_sOrd[i].ticket) < 0)
         AddRow(SRC_ORD, g_sOrd[i].ticket, DST_ORD, 0, g_sOrd[i].volume, g_sOrd[i].volume, MapSymbol(g_sOrd[i].symbol));
   if(g_snapLastSeq > g_ackSeq)
      g_ackSeq = g_snapLastSeq;
   g_needBaseline = false;
   g_mapDirty = true;
   Print("[DST] baseline applied: ", np, " existing position(s) and ", no, " pending order(s) on Source are IGNORED (InpSyncExistingOnStart=false)");
  }

void Reconcile()
  {
   string why = "";
   if(!ReconcileAllowed(why))
      return;
   RefreshMapping();
   ReconcileOrders();
   ReconcilePositions();
   //--- events up to the snapshot are all handled: acknowledge the snapshot's sequence
   if(g_snapLastSeq > g_ackSeq && NoPendingEventsUpTo(g_snapLastSeq))
     {
      g_ackSeq = g_snapLastSeq;
      g_mapDirty = true;
     }
   g_lastSync = TimeLocal();
  }

//+------------------------------------------------------------------+
//| Status file, chart comment                                       |
//+------------------------------------------------------------------+
int CountCopiedPositions()
  {
   int c = 0;
   for(int i = 0; i < ArraySize(g_map); i++)
      if(g_map[i].srcKind == SRC_POS && g_map[i].dstTicket > 0 && g_map[i].dstKind != DST_ORD)
         c++;
   return c;
  }

int CountPendingCopies()
  {
   int c = 0;
   for(int i = 0; i < ArraySize(g_map); i++)
      if(g_map[i].srcKind == SRC_ORD && g_map[i].dstKind == DST_ORD && g_map[i].dstTicket > 0)
         c++;
   return c;
  }

void WriteDestStatus()
  {
   string lines[1];
   lines[0] = "YMC|" + IntegerToString(YM_PROTO_VERSION) + "|DSTATUS|" + (string)(long)TimeGMT() + "|" + g_state + "|" + (string)g_login + "|" +
              (string)g_ackSeq + "|" + IntegerToString(CountCopiedPositions()) + "|" + IntegerToString(CountPendingCopies()) + "|" +
              IntegerToString(g_okOps) + "|" + IntegerToString(g_failOps) + "|" + g_session + "|" + YM_Clean(g_lastErr);
   if(!YM_WriteFileAtomic("status_dest.dat", lines, 1))
      YM_Log("cannot write status_dest.dat: " + g_lastErr);
  }

void UpdateComment(const bool force)
  {
   long nowMs = NowMs();
   if(!force && nowMs - g_lastCommentMs < 1000)
      return;
   g_lastCommentMs = nowMs;
   string s = "===== YanaMiku TradeCopier MT4 (DESTINATION) =====\n";
   s += "Channel                   : " + (g_folderName == "YanaMikuCopier" ? "(default)" : StringSubstr(g_folderName, 15)) + "\n";
   s += "Destination Account Login : " + (string)g_login + "  [" + g_server + "]  HEDGING\n";
   s += "State                     : " + g_state + (InpCopierEnabled ? "" : "  (InpCopierEnabled=false)") + "\n";
   s += "Source Connection Status  : " + g_srcMsg + "\n";
   s += "Source Account            : " + (string)g_srcLogin + "  snapshot seq " + (string)g_snapSeq + "\n";
   s += "Copied Positions          : " + IntegerToString(CountCopiedPositions()) + "\n";
   s += "Pending Orders            : " + IntegerToString(CountPendingCopies()) + "\n";
   s += "Successful Operations     : " + IntegerToString(g_okOps) + "\n";
   s += "Failed Operations         : " + IntegerToString(g_failOps) + "\n";
   s += "Last Sync Time            : " + (g_lastSync > 0 ? TimeToString(g_lastSync, TIME_DATE | TIME_SECONDS) : "-") + "\n";
   s += "Last Acked Event          : " + (string)g_ackSeq + "\n";
   s += "Last Error                : " + (g_lastErr == "" ? "-" : g_lastErr) + "\n";
   if(g_blocked)
      s += "!! BLOCKED: " + g_blockMsg + "\n";
   if(g_snapErr != "" || g_evErr != "")
      s += "File problem: " + g_snapErr + " " + g_evErr + "\n";
   Comment(s);
  }

//+------------------------------------------------------------------+
//| Safety checks                                                    |
//+------------------------------------------------------------------+
void CheckSafety()
  {
   g_blocked = false;
   g_blockMsg = "";
   if(!g_snapValid)
      return;
   if(g_snapLogin == g_login && g_snapServer == YM_Clean(g_server))
     {
      g_blocked = true;
      g_blockMsg = "Source and Destination are the SAME account - nothing will be executed";
      return;
     }
   if(g_mapSrcLogin == 0)
     {
      g_mapSrcLogin = g_snapLogin;
      g_mapDirty = true;
      return;
     }
   if(g_mapSrcLogin != g_snapLogin)
     {
      if(InpResetOnSourceChange)
        {
         Print("[DST] Source account changed (", g_mapSrcLogin, " -> ", g_snapLogin, "): mapping reset (no positions are closed). Existing copies stay open untouched.");
         ArrayResize(g_map, 0);
         ArrayResize(g_intents, 0);
         ArrayResize(g_evSt, 0);
         g_ackSeq = 0;
         g_mapSrcLogin = g_snapLogin;
         g_mapDirty = true;
        }
      else
        {
         g_blocked = true;
         g_blockMsg = "Source account changed (" + (string)g_mapSrcLogin + " -> " + (string)g_snapLogin +
                      "). Set InpResetOnSourceChange=true to adopt the new Source (nothing is closed).";
        }
     }
   if(g_snapLastSeq > 0 && g_snapLastSeq < g_ackSeq)
     {
      Print("[DST] Source sequence regressed (head ", g_snapLastSeq, " < ack ", g_ackSeq, "): ack reset, events will be replayed idempotently");
      g_ackSeq = 0;
      g_lastSeqSeen = 0;
      g_mapDirty = true;
     }
  }

//+------------------------------------------------------------------+
//| Main cycle                                                       |
//+------------------------------------------------------------------+
void RunCycle()
  {
   if(g_inCycle)
      return;
   g_inCycle = true;
   long nowMs = NowMs();

   ReadSource();
   CheckSafety();

   bool connected = (IsConnected() != 0);
   bool warm = (nowMs - g_startMs >= 3000);

   if(!InpCopierEnabled)
      g_state = "PAUSED";
   else
      if(g_blocked)
         g_state = "BLOCKED";
      else
         if(!connected)
            g_state = "DEST_DISCONNECTED";
         else
            if(!warm)
               g_state = "WARMUP";
            else
               if(!g_srcReliable)
                  g_state = "WAIT_SOURCE";
               else
                  g_state = "RUNNING";

   bool active = (InpCopierEnabled && !g_blocked && connected && warm);
   if(active)
     {
      ApplyBaseline();
      if(!g_needBaseline)
        {
         ProcessEvents();
         if(nowMs - g_lastReconMs >= (long)InpReconcileIntervalSec * 1000)
           {
            Reconcile();
            g_lastReconMs = nowMs;
           }
        }
      if(g_mapDirty)
         SaveMapping();
     }
   if(nowMs - g_lastStatusMs >= 1000)
     {
      WriteDestStatus();
      g_lastStatusMs = nowMs;
     }
   UpdateComment(false);
   g_inCycle = false;
  }

//+------------------------------------------------------------------+
//| Input validation + expert handlers                               |
//+------------------------------------------------------------------+
bool ValidateInputs()
  {
   bool ok = true;
   if(InpLotMultiplier <= 0.0 || InpLotMultiplier > 1000.0)
     {
      Print("[DST] INIT ERROR: InpLotMultiplier must be in (0, 1000]");
      ok = false;
     }
   if(InpFixedLot < 0.0 || InpFixedLot > 100000.0)
     {
      Print("[DST] INIT ERROR: InpFixedLot must be 0 (disabled) or a positive lot size");
      ok = false;
     }
   if(InpCopyMagicNumber < 0)
     {
      Print("[DST] INIT ERROR: InpCopyMagicNumber must be >= 0");
      ok = false;
     }
   if(InpSourceMagicFilter < 0)
     {
      Print("[DST] INIT ERROR: InpSourceMagicFilter must be >= 0 (0 = all)");
      ok = false;
     }
   if(InpSyncIntervalMs < 50 || InpSyncIntervalMs > 60000)
     {
      Print("[DST] INIT ERROR: InpSyncIntervalMs must be 50..60000");
      ok = false;
     }
   if(InpRetryIntervalMs < 100 || InpRetryIntervalMs > 600000)
     {
      Print("[DST] INIT ERROR: InpRetryIntervalMs must be 100..600000");
      ok = false;
     }
   if(InpMaxRetry < 1 || InpMaxRetry > 100)
     {
      Print("[DST] INIT ERROR: InpMaxRetry must be 1..100");
      ok = false;
     }
   if(InpMaxSlippagePoints < 0 || InpMaxSlippagePoints > 100000)
     {
      Print("[DST] INIT ERROR: InpMaxSlippagePoints must be >= 0");
      ok = false;
     }
   if(InpMaxSpreadPoints < 0)
     {
      Print("[DST] INIT ERROR: InpMaxSpreadPoints must be >= 0 (0 = off)");
      ok = false;
     }
   if(InpSourceTimeoutSec < 3 || InpSourceTimeoutSec > 3600)
     {
      Print("[DST] INIT ERROR: InpSourceTimeoutSec must be 3..3600");
      ok = false;
     }
   if(InpReconcileIntervalSec < 1 || InpReconcileIntervalSec > 3600)
     {
      Print("[DST] INIT ERROR: InpReconcileIntervalSec must be 1..3600");
      ok = false;
     }
   if(!InpCopyMarketPositions && !InpCopyPendingOrders)
     {
      Print("[DST] INIT ERROR: both InpCopyMarketPositions and InpCopyPendingOrders are false - nothing to copy");
      ok = false;
     }
   return ok;
  }

int OnInit()
  {
   if(!YM_SetChannel())
      return INIT_PARAMETERS_INCORRECT;
   if(!ValidateInputs())
      return INIT_PARAMETERS_INCORRECT;
   if(IsTesting())
     {
      Print("[DST] INIT ERROR: not supported in Strategy Tester");
      return INIT_FAILED;
     }
   g_login  = AccountInfoInteger(ACCOUNT_LOGIN);
   g_server = AccountInfoString(ACCOUNT_SERVER);
   if(g_login <= 0)
     {
      Print("[DST] INIT ERROR: terminal is not logged in to an account");
      return INIT_FAILED;
     }
   if(AccountInfoInteger(ACCOUNT_TRADE_ALLOWED) == 0)
      Print("[DST] WARNING: trading is not allowed on this account (investor password / disabled). Orders will be rejected.");
   if(!IsExpertEnabled() || !IsTradeAllowed())
      Print("[DST] WARNING: AutoTrading is off or 'Allow live trading' is disabled for this EA. Enable it, otherwise no order can be sent.");

   g_session = (string)(long)TimeGMT();
   bool fc = FolderCreate(YM_FOLDER_NAME, FILE_COMMON);
   if(!fc)
      YM_Log("FolderCreate returned false (folder may already exist) err=" + IntegerToString(GetLastError()));

   LoadMapping();
   RebuildMappingFromDest();
   RecoverAllIntents();
   g_needBaseline = (g_mapFresh && !InpSyncExistingOnStart);
   if(g_needBaseline)
      Print("[DST] fresh start with InpSyncExistingOnStart=false: existing Source positions/orders will be ignored");
   if(g_mapDirty)
      SaveMapping();

   g_startMs = NowMs();
   if(!EventSetMillisecondTimer(InpSyncIntervalMs))
     {
      Print("[DST] INIT ERROR: cannot start timer");
      return INIT_FAILED;
     }
   Print("[DST] TradeCopier MT4 started. Account ", g_login, " @ ", g_server, " (HEDGING), folder ", g_folder, ", ack=", g_ackSeq);
   UpdateComment(true);
   return INIT_SUCCEEDED;
  }

void OnDeinit(const int reason)
  {
   EventKillTimer();
   if(g_mapDirty)
      SaveMapping();
   g_state = "STOPPED";
   WriteDestStatus();
   Comment("");
   Print("[DST] TradeCopier MT4 stopped, reason=", reason);
  }

void OnTimer()
  {
   RunCycle();
  }

void OnTick()
  {
  }
//+------------------------------------------------------------------+
