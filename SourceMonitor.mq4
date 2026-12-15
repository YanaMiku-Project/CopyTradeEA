//+------------------------------------------------------------------+
//|                                               SourceMonitor.mq4  |
//|            YanaMiku MT4 Local Trade Copier  -  SOURCE (READ-ONLY) |
//+------------------------------------------------------------------+
#property copyright   "YanaMiku"
#property version     "1.10"
#property strict
#property description "READ-ONLY monitor for the Source account (login with INVESTOR password)."
#property description "Publishes snapshot/events/status into FILE_COMMON\\YanaMikuCopier[_channel]\\"
#property description "This EA NEVER sends any trade request. Works with TradeCopier.mq4 and TradeCopier.mq5."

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

//--- inputs
input string InpChannel         = "";     // Channel name (must match the Destination EA; empty = default)
input long   InpIgnoreMagic     = 0;      // Ignore trades with this magic (0 = off). Use Destination copy magic to avoid copy loops
input int    InpScanIntervalMs  = 200;    // Scan interval (ms)
input int    InpHeartbeatMs     = 1000;   // Heartbeat / status interval (ms)
input int    InpForceSnapshotSec = 3;     // Re-publish snapshot at least every N seconds
input int    InpMissingConfirmSec = 10;   // Max wait to confirm a vanished position/order (seconds)
input int    InpMaxJournalEvents = 20000; // Max un-acknowledged events kept in journal
input bool   InpLogEnabled      = true;   // Print detailed log

//--- data structures
struct SPos
  {
   ulong  ident;      // stable identity (first ticket of the partial-close chain)
   ulong  ticket;     // current real ticket
   string symbol;
   int    type;
   double volume;
   double priceOpen;
   double sl;
   double tp;
   long   magic;
   long   timeMsc;
   ulong  origOrder;
   long   missSince;
   string cmt;        // not published
  };

struct SOrd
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
   long   missSince;
  };

struct SEvt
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

//--- globals
SPos   g_prevPos[];
SPos   g_curPos[];
SOrd   g_prevOrd[];
SOrd   g_curOrd[];
SEvt   g_events[];

ulong  g_nextSeq        = 1;
bool   g_havePrev       = false;
bool   g_journalDirty   = true;
bool   g_snapDirty      = true;
ulong  g_snapSeq        = 0;
long   g_snapGmt        = 0;
long   g_login          = 0;
string g_server         = "";
string g_session        = "";
ulong  g_lastEventId    = 0;
string g_lastEventType  = "-";
ulong  g_dropped        = 0;
ulong  g_txCount        = 0;
string g_lastTx         = "-";
string g_comm           = "STARTING";
string g_lastErr        = "";
ulong  g_ackSeq         = 0;
long   g_destHb         = 0;
string g_destState      = "-";
long   g_lastHbMs       = 0;
long   g_lastAckMs      = 0;
long   g_lastCommentMs  = 0;
long   g_lastCycleMs    = 0;
bool   g_connected      = false;
ulong  g_scanFails      = 0;
bool   g_inCycle        = false;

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
         Print("[SRC] INIT ERROR: InpChannel may only contain letters, digits, '_' and '-'");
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
      Print("[SRC] ", msg);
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

ulong YM_MaxU(const ulong a, const ulong b)
  {
   return (a > b) ? a : b;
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

//--- state of a vanished market order according to history:
//--- 1 = fully closed, 2 = only partially closed (remainder expected under a new ticket), 0 = unknown
int YM_CloseState(const ulong ticket, const double prevVol)
  {
   if(!OrderSelect((int)ticket, SELECT_BY_TICKET))
      return 0;
   if(OrderCloseTime() == 0)
      return 0;
   if(OrderType() > OP_SELL)
      return 1;
   if(OrderLots() < prevVol - 0.0000001)
      return 2;
   return 1;
  }

//+------------------------------------------------------------------+
//| Array helpers                                                    |
//+------------------------------------------------------------------+
int FindPos(SPos &arr[], const ulong ident)
  {
   int n = ArraySize(arr);
   for(int i = 0; i < n; i++)
      if(arr[i].ident == ident)
         return i;
   return -1;
  }

int FindPosByTicket(SPos &arr[], const ulong ticket)
  {
   int n = ArraySize(arr);
   for(int i = 0; i < n; i++)
      if(arr[i].ticket == ticket)
         return i;
   return -1;
  }

int FindOrd(SOrd &arr[], const ulong ticket)
  {
   int n = ArraySize(arr);
   for(int i = 0; i < n; i++)
      if(arr[i].ticket == ticket)
         return i;
   return -1;
  }

void AppendPos(SPos &arr[], const SPos &p)
  {
   int n = ArraySize(arr);
   ArrayResize(arr, n + 1);
   arr[n] = p;
  }

void AppendOrd(SOrd &arr[], const SOrd &o)
  {
   int n = ArraySize(arr);
   ArrayResize(arr, n + 1);
   arr[n] = o;
  }

void CopyPosArray(SPos &src[], SPos &dst[])
  {
   int n = ArraySize(src);
   ArrayResize(dst, n);
   for(int i = 0; i < n; i++)
      dst[i] = src[i];
  }

void CopyOrdArray(SOrd &src[], SOrd &dst[])
  {
   int n = ArraySize(src);
   ArrayResize(dst, n);
   for(int i = 0; i < n; i++)
      dst[i] = src[i];
  }

//+------------------------------------------------------------------+
//| Event journal                                                    |
//+------------------------------------------------------------------+
string EvtLine(const SEvt &e)
  {
   return "V|" + (string)e.seq + "|" + (string)e.gmt + "|" + e.type + "|" + (string)e.id + "|" + (string)e.id2 + "|" +
          YM_Clean(e.symbol) + "|" + IntegerToString(e.otype) + "|" + YM_D(e.vol) + "|" + YM_D(e.vol2) + "|" +
          YM_D(e.price) + "|" + YM_D(e.price2) + "|" + YM_D(e.sl) + "|" + YM_D(e.tp) + "|" + (string)e.magic + "|" +
          IntegerToString(e.expType) + "|" + (string)e.expGmt;
  }

bool ParseEvtRow(string &p[], SEvt &e)
  {
   if(ArraySize(p) < 17 || p[0] != "V")
      return false;
   e.seq     = YM_PU(p[1]);
   e.gmt     = StringToInteger(p[2]);
   e.type    = p[3];
   e.id      = YM_PU(p[4]);
   e.id2     = YM_PU(p[5]);
   e.symbol  = p[6];
   e.otype   = (int)StringToInteger(p[7]);
   e.vol     = YM_PD(p[8]);
   e.vol2    = YM_PD(p[9]);
   e.price   = YM_PD(p[10]);
   e.price2  = YM_PD(p[11]);
   e.sl      = YM_PD(p[12]);
   e.tp      = YM_PD(p[13]);
   e.magic   = StringToInteger(p[14]);
   e.expType = (int)StringToInteger(p[15]);
   e.expGmt  = StringToInteger(p[16]);
   return (e.seq > 0);
  }

void AddEvent(const string type, const ulong id, const ulong id2, const string symbol, const int otype,
              const double vol, const double vol2, const double price, const double price2,
              const double sl, const double tp, const long magic, const int expType, const long expGmt)
  {
   SEvt e;
   e.seq     = g_nextSeq;
   g_nextSeq++;
   e.gmt     = (long)TimeGMT();
   e.type    = type;
   e.id      = id;
   e.id2     = id2;
   e.symbol  = symbol;
   e.otype   = otype;
   e.vol     = vol;
   e.vol2    = vol2;
   e.price   = price;
   e.price2  = price2;
   e.sl      = sl;
   e.tp      = tp;
   e.magic   = magic;
   e.expType = expType;
   e.expGmt  = expGmt;

   int n = ArraySize(g_events);
   if(n >= InpMaxJournalEvents)
     {
      for(int i = 1; i < n; i++)
         g_events[i - 1] = g_events[i];
      n--;
      ArrayResize(g_events, n);
      g_dropped++;
      Print("[SRC] WARNING: journal full (", InpMaxJournalEvents, "), oldest unacknowledged event dropped. Destination will repair via snapshot reconciliation.");
     }
   ArrayResize(g_events, n + 1);
   g_events[n] = e;
   g_journalDirty = true;
   g_snapDirty = true;
   g_lastEventId = e.seq;
   g_lastEventType = type;
   YM_Log("EVENT #" + (string)e.seq + " " + type + " id=" + (string)id + " " + symbol + " vol=" + DoubleToString(vol, 2));
  }

void EmitPos(const string type, const SPos &p, const double vol2)
  {
   AddEvent(type, p.ident, p.origOrder, p.symbol, p.type, p.volume, vol2, p.priceOpen, 0.0, p.sl, p.tp, p.magic, 0, 0);
  }

void EmitOrd(const string type, const SOrd &o, const ulong id2)
  {
   AddEvent(type, o.ticket, id2, o.symbol, o.type, o.volume, 0.0, o.price, o.stopLimit, o.sl, o.tp, o.magic, o.expType, o.expGmt);
  }

//+------------------------------------------------------------------+
//| Terminal scan                                                    |
//+------------------------------------------------------------------+
//--- give every market order a stable identity; a partial-close remainder inherits the identity of its parent
void ResolveIdentities()
  {
   int n = ArraySize(g_curPos);
   for(int i = 0; i < n; i++)
     {
      int j = FindPosByTicket(g_prevPos, g_curPos[i].ticket);
      if(j >= 0)
        {
         g_curPos[i].ident     = g_prevPos[j].ident;
         g_curPos[i].origOrder = g_prevPos[j].origOrder;
         continue;
        }
      g_curPos[i].ident     = g_curPos[i].ticket;
      g_curPos[i].origOrder = g_curPos[i].ticket;
      string cm = g_curPos[i].cmt;
      int t = 0;
      int depth = 0;
      while(depth < 6 && YM_ParseFrom(cm, t))
        {
         int k = FindPosByTicket(g_prevPos, (ulong)t);
         if(k >= 0 && FindPosByTicket(g_curPos, (ulong)t) < 0)
           {
            g_curPos[i].ident     = g_prevPos[k].ident;
            g_curPos[i].origOrder = g_prevPos[k].origOrder;
            break;
           }
         if(!OrderSelect(t, SELECT_BY_TICKET))
            break;
         cm = OrderComment();
         depth++;
        }
     }
  }

bool ScanTerminal()
  {
   ArrayResize(g_curPos, 0);
   ArrayResize(g_curOrd, 0);

   long off = YM_ServerOffsetSec();
   int total = OrdersTotal();
   for(int i = 0; i < total; i++)
     {
      if(!OrderSelect(i, SELECT_BY_POS, MODE_TRADES))
         return false;
      int ty = OrderType();
      long magic = (long)OrderMagicNumber();
      if(InpIgnoreMagic != 0 && magic == InpIgnoreMagic)
         continue;
      if(ty == OP_BUY || ty == OP_SELL)
        {
         SPos p;
         p.ticket    = (ulong)OrderTicket();
         p.ident     = p.ticket;
         p.symbol    = OrderSymbol();
         p.type      = ty;
         p.volume    = OrderLots();
         p.priceOpen = OrderOpenPrice();
         p.sl        = OrderStopLoss();
         p.tp        = OrderTakeProfit();
         p.magic     = magic;
         p.timeMsc   = (long)OrderOpenTime() * 1000;
         p.origOrder = p.ticket;
         p.missSince = 0;
         p.cmt       = OrderComment();
         AppendPos(g_curPos, p);
        }
      else
         if(ty >= OP_BUYLIMIT && ty <= OP_SELLSTOP)
           {
            SOrd o;
            o.ticket    = (ulong)OrderTicket();
            o.symbol    = OrderSymbol();
            o.type      = ty;
            o.volume    = OrderLots();
            o.price     = OrderOpenPrice();
            o.stopLimit = 0.0;
            o.sl        = OrderStopLoss();
            o.tp        = OrderTakeProfit();
            o.magic     = magic;
            o.timeSetup = (long)OrderOpenTime();
            long ex     = (long)OrderExpiration();
            if(ex > 0)
              {
               o.expType = 2;     // SPECIFIED
               ex -= off;
              }
            else
               o.expType = 0;     // GTC
            o.expGmt    = ex;
            o.missSince = 0;
            AppendOrd(g_curOrd, o);
           }
     }
   if(OrdersTotal() != total)
      return false;

   ResolveIdentities();
   return true;
  }

//--- 0 = unknown yet, 1 = filled (posId set), 2 = deleted / cancelled / expired
int ClassifyVanishedOrder(const ulong ticket, ulong &posId)
  {
   posId = 0;
   int n = ArraySize(g_curPos);
   for(int i = 0; i < n; i++)
      if(g_curPos[i].ticket == ticket || g_curPos[i].origOrder == ticket)
        {
         posId = g_curPos[i].ident;
         return 1;
        }
   if(OrderSelect((int)ticket, SELECT_BY_TICKET))
     {
      if(OrderType() <= OP_SELL)
        {
         posId = ticket;      // MT4 keeps the same ticket when a pending order is triggered
         return 1;
        }
      if(OrderCloseTime() > 0)
         return 2;
     }
   return 0;
  }

bool OrdChanged(const SOrd &a, const SOrd &b)
  {
   if(MathAbs(a.price - b.price) > 1e-9)
      return true;
   if(MathAbs(a.stopLimit - b.stopLimit) > 1e-9)
      return true;
   if(MathAbs(a.sl - b.sl) > 1e-9)
      return true;
   if(MathAbs(a.tp - b.tp) > 1e-9)
      return true;
   if(MathAbs(a.volume - b.volume) > 1e-9)
      return true;
   if(a.expType != b.expType)
      return true;
   if(a.expGmt != b.expGmt)
      return true;
   return false;
  }

//+------------------------------------------------------------------+
//| Diff previous state vs current scan -> events                    |
//+------------------------------------------------------------------+
void DiffAndEmit(const long nowGmt)
  {
   //--- ORDERS first, so ORD_FILLED always precedes the POS_OPEN it produced
   int nPrevO = ArraySize(g_prevOrd);
   for(int i = 0; i < nPrevO; i++)
     {
      int j = FindOrd(g_curOrd, g_prevOrd[i].ticket);
      if(j >= 0)
        {
         if(OrdChanged(g_prevOrd[i], g_curOrd[j]))
            EmitOrd("ORD_MODIFY", g_curOrd[j], 0);
         continue;
        }
      ulong posId = 0;
      int cls = ClassifyVanishedOrder(g_prevOrd[i].ticket, posId);
      if(cls == 0)
        {
         long ms = g_prevOrd[i].missSince;
         if(ms == 0)
            ms = nowGmt;
         if(nowGmt - ms < InpMissingConfirmSec)
           {
            SOrd keep = g_prevOrd[i];
            keep.missSince = ms;
            AppendOrd(g_curOrd, keep);
            continue;
           }
         cls = 2;
        }
      if(cls == 1)
         EmitOrd("ORD_FILLED", g_prevOrd[i], posId);
      else
         EmitOrd("ORD_DELETE", g_prevOrd[i], 0);
     }
   int nCurO = ArraySize(g_curOrd);
   for(int j = 0; j < nCurO; j++)
      if(FindOrd(g_prevOrd, g_curOrd[j].ticket) < 0)
         EmitOrd("ORD_OPEN", g_curOrd[j], 0);

   //--- POSITIONS
   int nPrevP = ArraySize(g_prevPos);
   for(int i = 0; i < nPrevP; i++)
     {
      int j = FindPos(g_curPos, g_prevPos[i].ident);
      if(j >= 0)
        {
         if(g_prevPos[i].type != g_curPos[j].type)
           {
            EmitPos("POS_CLOSE", g_prevPos[i], 0.0);
            EmitPos("POS_OPEN", g_curPos[j], 0.0);
            continue;
           }
         if(g_curPos[j].volume < g_prevPos[i].volume - 1e-8)
            EmitPos("POS_PARTIAL", g_curPos[j], g_prevPos[i].volume);
         else
            if(g_curPos[j].volume > g_prevPos[i].volume + 1e-8)
               EmitPos("POS_VOLUME", g_curPos[j], g_prevPos[i].volume);
         if(MathAbs(g_curPos[j].sl - g_prevPos[i].sl) > 1e-9 || MathAbs(g_curPos[j].tp - g_prevPos[i].tp) > 1e-9)
            EmitPos("POS_MODIFY", g_curPos[j], 0.0);
         continue;
        }
      //--- vanished: never assume closed without proof (anti false-close). A partially-closed
      //--- ticket is NOT a close: wait for the remainder to show up under its new ticket.
      int cst = YM_CloseState(g_prevPos[i].ticket, g_prevPos[i].volume);
      bool closed = (cst == 1);
      long ms = g_prevPos[i].missSince;
      if(!closed)
        {
         if(ms == 0)
            ms = nowGmt;
         if(nowGmt - ms < InpMissingConfirmSec)
           {
            SPos keep = g_prevPos[i];
            keep.missSince = ms;
            AppendPos(g_curPos, keep);
            continue;
           }
         Print("[SRC] WARNING: position ", g_prevPos[i].ident, " vanished without full close in history; accepted as closed after ", InpMissingConfirmSec, "s");
        }
      EmitPos("POS_CLOSE", g_prevPos[i], 0.0);
     }
   int nCurP = ArraySize(g_curPos);
   for(int j = 0; j < nCurP; j++)
      if(FindPos(g_prevPos, g_curPos[j].ident) < 0)
         EmitPos("POS_OPEN", g_curPos[j], 0.0);

   if(nCurP != nPrevP || nCurO != nPrevO)
      g_snapDirty = true;
  }

//+------------------------------------------------------------------+
//| Publishing                                                       |
//+------------------------------------------------------------------+
bool PublishEvents()
  {
   int n = ArraySize(g_events);
   string lines[];
   ArrayResize(lines, n + 1);
   lines[0] = "YMC|" + IntegerToString(YM_PROTO_VERSION) + "|EVENTS|" + (string)(g_nextSeq - 1) + "|" +
              (string)(long)TimeGMT() + "|" + (string)g_login + "|" + g_session;
   for(int i = 0; i < n; i++)
      lines[i + 1] = EvtLine(g_events[i]);
   return YM_WriteFileAtomic("events.dat", lines, n + 1);
  }

bool PublishSnapshot(const long nowGmt)
  {
   int np = ArraySize(g_prevPos);
   int no = ArraySize(g_prevOrd);
   string lines[];
   ArrayResize(lines, 1 + np + no);
   ulong seq = g_snapSeq + 1;
   //--- margin mode field: MT4 is always a hedging account (2 = ACCOUNT_MARGIN_MODE_RETAIL_HEDGING)
   lines[0] = "YMC|" + IntegerToString(YM_PROTO_VERSION) + "|SNAPSHOT|" + (string)seq + "|" + (string)nowGmt + "|" +
              (string)g_login + "|" + (string)(g_nextSeq - 1) + "|2|" +
              YM_Clean(g_server) + "|" + g_session;
   int k = 1;
   for(int i = 0; i < np; i++)
     {
      lines[k] = "P|" + (string)g_prevPos[i].ident + "|" + (string)g_prevPos[i].ticket + "|" + YM_Clean(g_prevPos[i].symbol) + "|" +
                 IntegerToString(g_prevPos[i].type) + "|" + YM_D(g_prevPos[i].volume) + "|" + YM_D(g_prevPos[i].priceOpen) + "|" +
                 YM_D(g_prevPos[i].sl) + "|" + YM_D(g_prevPos[i].tp) + "|" + (string)g_prevPos[i].magic + "|" +
                 (string)g_prevPos[i].timeMsc + "|" + (string)g_prevPos[i].origOrder;
      k++;
     }
   for(int i = 0; i < no; i++)
     {
      lines[k] = "O|" + (string)g_prevOrd[i].ticket + "|" + YM_Clean(g_prevOrd[i].symbol) + "|" + IntegerToString(g_prevOrd[i].type) + "|" +
                 YM_D(g_prevOrd[i].volume) + "|" + YM_D(g_prevOrd[i].price) + "|" + YM_D(g_prevOrd[i].stopLimit) + "|" +
                 YM_D(g_prevOrd[i].sl) + "|" + YM_D(g_prevOrd[i].tp) + "|" + (string)g_prevOrd[i].magic + "|" +
                 (string)g_prevOrd[i].timeSetup + "|" + IntegerToString(g_prevOrd[i].expType) + "|" + (string)g_prevOrd[i].expGmt;
      k++;
     }
   if(!YM_WriteFileAtomic("snapshot.dat", lines, k))
      return false;
   g_snapSeq = seq;
   g_snapGmt = nowGmt;
   g_snapDirty = false;
   return true;
  }

bool PublishStatus(const string state)
  {
   string lines[1];
   lines[0] = "YMC|" + IntegerToString(YM_PROTO_VERSION) + "|STATUS|" + (string)(long)TimeGMT() + "|" + state + "|" +
              (string)g_login + "|" + IntegerToString(ArraySize(g_prevPos)) + "|" + IntegerToString(ArraySize(g_prevOrd)) + "|" +
              (string)(g_nextSeq - 1) + "|" + (string)g_snapSeq + "|" + (string)g_snapGmt + "|" + g_session;
   return YM_WriteFileAtomic("status.dat", lines, 1);
  }

void ReadDestinationAndCompact()
  {
   string ln[];
   string p[];
   int rc = YM_ReadFileLines("mapping.dat", ln);
   if(rc == YM_READ_OK && YM_ParseHeader(ln[0], "MAPPING", p) == 0 && ArraySize(p) > 6)
     {
      long srcLogin = StringToInteger(p[5]);
      ulong ack = YM_PU(p[6]);
      if(srcLogin == 0 || srcLogin == g_login)
        {
         if(ack > g_nextSeq - 1)
           {
            YM_Log("ACK " + (string)ack + " is ahead of journal head " + (string)(g_nextSeq - 1) + " (stale mapping?) - ignored");
           }
         else
           {
            g_ackSeq = ack;
            int n = ArraySize(g_events);
            int keepFrom = 0;
            while(keepFrom < n && g_events[keepFrom].seq <= ack)
               keepFrom++;
            if(keepFrom > 0)
              {
               for(int i = keepFrom; i < n; i++)
                  g_events[i - keepFrom] = g_events[i];
               ArrayResize(g_events, n - keepFrom);
               g_journalDirty = true;
               YM_Log("journal compacted: " + IntegerToString(keepFrom) + " acknowledged event(s) removed");
              }
           }
        }
     }
   rc = YM_ReadFileLines("status_dest.dat", ln);
   if(rc == YM_READ_OK && YM_ParseHeader(ln[0], "DSTATUS", p) == 0 && ArraySize(p) > 5)
     {
      g_destHb = StringToInteger(p[3]);
      g_destState = p[4];
     }
   long age = (long)TimeGMT() - g_destHb;
   if(g_destHb == 0)
      g_comm = "WAITING FOR DESTINATION (no heartbeat yet)";
   else
      if(age > 30)
         g_comm = "DESTINATION HEARTBEAT STALE (" + (string)age + "s) - events kept in journal";
      else
         g_comm = "OK - destination " + g_destState + " (heartbeat " + (string)age + "s ago, ack=" + (string)g_ackSeq + ")";
  }

//+------------------------------------------------------------------+
//| State restore after restart                                      |
//+------------------------------------------------------------------+
void RestoreState()
  {
   ulong maxSeq = 0;
   string ln[];
   string p[];

   int rc = YM_ReadFileLines("events.dat", ln);
   if(rc == YM_READ_OK)
     {
      int hr = YM_ParseHeader(ln[0], "EVENTS", p);
      if(hr == 0 && ArraySize(p) > 3)
        {
         maxSeq = YM_MaxU(maxSeq, YM_PU(p[3]));
         int n = ArraySize(ln);
         for(int i = 1; i < n; i++)
           {
            string r[];
            StringSplit(ln[i], '|', r);
            SEvt e;
            if(ParseEvtRow(r, e))
              {
               int m = ArraySize(g_events);
               ArrayResize(g_events, m + 1);
               g_events[m] = e;
               maxSeq = YM_MaxU(maxSeq, e.seq);
              }
           }
         Print("[SRC] journal restored: ", ArraySize(g_events), " un-acknowledged event(s)");
        }
      else
         Print("[SRC] events.dat header invalid/version mismatch (code ", hr, ") - journal not restored");
     }
   else
      if(rc != YM_READ_MISSING)
         Print("[SRC] events.dat unusable: ", YM_ReadText(rc), " - journal not restored");

   rc = YM_ReadFileLines("status.dat", ln);
   if(rc == YM_READ_OK && YM_ParseHeader(ln[0], "STATUS", p) == 0 && ArraySize(p) > 8)
      maxSeq = YM_MaxU(maxSeq, YM_PU(p[8]));

   rc = YM_ReadFileLines("snapshot.dat", ln);
   if(rc == YM_READ_OK && YM_ParseHeader(ln[0], "SNAPSHOT", p) == 0 && ArraySize(p) > 6)
     {
      maxSeq = YM_MaxU(maxSeq, YM_PU(p[6]));
      g_snapSeq = YM_PU(p[3]);
      if(StringToInteger(p[5]) == g_login)
        {
         int n = ArraySize(ln);
         bool good = true;
         SPos tp[];
         SOrd to2[];
         for(int i = 1; i < n && good; i++)
           {
            string r[];
            int c = StringSplit(ln[i], '|', r);
            if(c >= 12 && r[0] == "P")
              {
               SPos x;
               x.ident = YM_PU(r[1]);
               x.ticket = YM_PU(r[2]);
               x.symbol = r[3];
               x.type = (int)StringToInteger(r[4]);
               x.volume = YM_PD(r[5]);
               x.priceOpen = YM_PD(r[6]);
               x.sl = YM_PD(r[7]);
               x.tp = YM_PD(r[8]);
               x.magic = StringToInteger(r[9]);
               x.timeMsc = StringToInteger(r[10]);
               x.origOrder = YM_PU(r[11]);
               x.missSince = 0;
               x.cmt = "";
               AppendPos(tp, x);
              }
            else
               if(c >= 13 && r[0] == "O")
                 {
                  SOrd y;
                  y.ticket = YM_PU(r[1]);
                  y.symbol = r[2];
                  y.type = (int)StringToInteger(r[3]);
                  y.volume = YM_PD(r[4]);
                  y.price = YM_PD(r[5]);
                  y.stopLimit = YM_PD(r[6]);
                  y.sl = YM_PD(r[7]);
                  y.tp = YM_PD(r[8]);
                  y.magic = StringToInteger(r[9]);
                  y.timeSetup = StringToInteger(r[10]);
                  y.expType = (int)StringToInteger(r[11]);
                  y.expGmt = StringToInteger(r[12]);
                  y.missSince = 0;
                  AppendOrd(to2, y);
                 }
               else
                  good = false;
           }
         if(good)
           {
            CopyPosArray(tp, g_prevPos);
            CopyOrdArray(to2, g_prevOrd);
            g_havePrev = true;
            Print("[SRC] previous snapshot restored (", ArraySize(g_prevPos), " pos, ", ArraySize(g_prevOrd),
                  " orders): changes made while this EA was offline will be emitted as events");
           }
        }
      else
         Print("[SRC] snapshot belongs to another account - ignored");
     }

   if(maxSeq == 0)
     {
      g_nextSeq = (ulong)TimeGMT() * 1000;
      Print("[SRC] no prior state: sequence starts at time-based base ", g_nextSeq);
     }
   else
      g_nextSeq = maxSeq + 1;
  }

//+------------------------------------------------------------------+
//| Chart comment                                                    |
//+------------------------------------------------------------------+
void UpdateComment(const bool force)
  {
   long nowMs = NowMs();
   if(!force && nowMs - g_lastCommentMs < 1000)
      return;
   g_lastCommentMs = nowMs;
   string s = "===== YanaMiku SourceMonitor MT4 (READ-ONLY) =====\n";
   s += "Channel              : " + (g_folderName == "YanaMikuCopier" ? "(default)" : StringSubstr(g_folderName, 15)) + "\n";
   s += "Source Account Login : " + (string)g_login + "  [" + g_server + "]\n";
   s += "Terminal Connected   : " + (g_connected ? "YES" : "NO") + "\n";
   s += "Positions            : " + IntegerToString(ArraySize(g_prevPos)) + "\n";
   s += "Pending Orders       : " + IntegerToString(ArraySize(g_prevOrd)) + "\n";
   s += "Last Snapshot Time   : " + (g_snapGmt > 0 ? TimeToString((datetime)g_snapGmt, TIME_DATE | TIME_SECONDS) + " GMT (seq " + (string)g_snapSeq + ")" : "-") + "\n";
   s += "Last Event ID        : " + (string)g_lastEventId + " (" + g_lastEventType + ")\n";
   s += "Journal (unacked)    : " + IntegerToString(ArraySize(g_events)) + "  dropped=" + (string)g_dropped + "\n";
   s += "Communication Status : " + g_comm + "\n";
   if(g_lastErr != "")
      s += "Last Error           : " + g_lastErr + "\n";
   Comment(s);
  }

//+------------------------------------------------------------------+
//| Main cycle                                                       |
//+------------------------------------------------------------------+
void RunCycle()
  {
   if(g_inCycle)
      return;
   g_inCycle = true;

   long nowGmt = (long)TimeGMT();
   long nowMs = NowMs();
   g_lastCycleMs = nowMs;
   g_connected = (IsConnected() != 0);

   if(!g_connected)
     {
      //--- do NOT scan: an offline terminal must never look like "everything closed"
      if(nowMs - g_lastHbMs >= InpHeartbeatMs)
        {
         PublishStatus("DISCONNECTED");
         g_lastHbMs = nowMs;
        }
      UpdateComment(false);
      g_inCycle = false;
      return;
     }

   if(!ScanTerminal())
     {
      g_scanFails++;
      g_lastErr = "scan inconsistent (orders changed during scan), retrying";
      g_inCycle = false;
      return;
     }

   if(!g_havePrev)
     {
      CopyPosArray(g_curPos, g_prevPos);
      CopyOrdArray(g_curOrd, g_prevOrd);
      g_havePrev = true;
      g_snapDirty = true;
      g_journalDirty = true;
      Print("[SRC] baseline taken: ", ArraySize(g_prevPos), " positions, ", ArraySize(g_prevOrd), " pending orders");
     }
   else
     {
      DiffAndEmit(nowGmt);
      CopyPosArray(g_curPos, g_prevPos);
      CopyOrdArray(g_curOrd, g_prevOrd);
     }

   if(nowMs - g_lastAckMs >= 1000)
     {
      ReadDestinationAndCompact();
      g_lastAckMs = nowMs;
     }

   //--- publish: events first, snapshot second, status last (readers rely on this order)
   bool journalOk = true;
   if(g_journalDirty)
     {
      if(PublishEvents())
         g_journalDirty = false;
      else
         journalOk = false;
     }
   if(journalOk && (g_snapDirty || nowGmt - g_snapGmt >= InpForceSnapshotSec))
     {
      if(!PublishSnapshot(nowGmt))
         journalOk = false;
     }
   if(nowMs - g_lastHbMs >= InpHeartbeatMs)
     {
      if(PublishStatus(journalOk ? "RUNNING" : "WRITE_ERROR"))
         g_lastHbMs = nowMs;
     }
   UpdateComment(false);
   g_inCycle = false;
  }

//+------------------------------------------------------------------+
//| Expert handlers                                                  |
//+------------------------------------------------------------------+
int OnInit()
  {
   if(!YM_SetChannel())
      return INIT_PARAMETERS_INCORRECT;
   if(InpScanIntervalMs < 50 || InpScanIntervalMs > 10000)
     {
      Print("[SRC] INIT ERROR: InpScanIntervalMs must be 50..10000");
      return INIT_PARAMETERS_INCORRECT;
     }
   if(InpHeartbeatMs < 200 || InpHeartbeatMs > 60000)
     {
      Print("[SRC] INIT ERROR: InpHeartbeatMs must be 200..60000");
      return INIT_PARAMETERS_INCORRECT;
     }
   if(InpForceSnapshotSec < 1 || InpForceSnapshotSec > 3600)
     {
      Print("[SRC] INIT ERROR: InpForceSnapshotSec must be 1..3600");
      return INIT_PARAMETERS_INCORRECT;
     }
   if(InpMissingConfirmSec < 1 || InpMissingConfirmSec > 600)
     {
      Print("[SRC] INIT ERROR: InpMissingConfirmSec must be 1..600");
      return INIT_PARAMETERS_INCORRECT;
     }
   if(InpMaxJournalEvents < 100 || InpMaxJournalEvents > 1000000)
     {
      Print("[SRC] INIT ERROR: InpMaxJournalEvents must be 100..1000000");
      return INIT_PARAMETERS_INCORRECT;
     }
   if(IsTesting())
     {
      Print("[SRC] INIT ERROR: not supported in Strategy Tester");
      return INIT_FAILED;
     }

   g_login  = AccountInfoInteger(ACCOUNT_LOGIN);
   g_server = AccountInfoString(ACCOUNT_SERVER);
   if(g_login <= 0)
     {
      Print("[SRC] INIT ERROR: terminal is not logged in to an account");
      return INIT_FAILED;
     }
   if(AccountInfoInteger(ACCOUNT_TRADE_ALLOWED) != 0)
      Print("[SRC] NOTE: account allows trading (not an investor login). This EA is still strictly read-only, but use the INVESTOR password on Source for extra safety.");

   g_session = (string)(long)TimeGMT();
   bool fc = FolderCreate(YM_FOLDER_NAME, FILE_COMMON);
   if(!fc)
      YM_Log("FolderCreate returned false (folder may already exist) err=" + IntegerToString(GetLastError()));

   RestoreState();

   if(!EventSetMillisecondTimer(InpScanIntervalMs))
     {
      Print("[SRC] INIT ERROR: cannot start timer");
      return INIT_FAILED;
     }
   Print("[SRC] SourceMonitor MT4 started. Account ", g_login, " @ ", g_server, ". Folder ", g_folder, ". Next event seq=", g_nextSeq);
   RunCycle();
   UpdateComment(true);
   return INIT_SUCCEEDED;
  }

void OnDeinit(const int reason)
  {
   EventKillTimer();
   PublishStatus("STOPPED");
   Comment("");
   Print("[SRC] SourceMonitor MT4 stopped, reason=", reason);
  }

void OnTimer()
  {
   RunCycle();
  }

void OnTick()
  {
   //--- MT4 has no OnTradeTransaction: a tick triggers an extra (throttled) scan for lower latency
   if(NowMs() - g_lastCycleMs >= 100)
      RunCycle();
  }
//+------------------------------------------------------------------+
