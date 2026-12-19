const {chromium} = require("playwright-core");
const assert = require("node:assert/strict");
const base = "http://127.0.0.1:8765";
(async () => {
  const browser = await chromium.launch({executablePath:process.env.CHROME || "/root/.cache/ms-playwright/chromium-1255/chrome-linux64/chrome",args:["--no-sandbox"]});
  try {
    for (const [width,height] of [[390,844],[1366,768],[1920,1080]]) {
      const mobile = width===390;
      const page = await browser.newPage({viewport:{width,height},isMobile:mobile,hasTouch:mobile});
      const errors=[];
      page.on('pageerror',e=>errors.push(e.message));
      page.on('console',m=>{if(m.type()==='error') errors.push(m.text())});
      await page.addInitScript(()=>{
        localStorage.pt_ui_v3_symbol='WLD/USDT:USDT';
        localStorage.pt_ui_v3_tf='15m';
        window.drawn = new Set();
        window.positions = {};
        const original=CanvasRenderingContext2D.prototype.fillText;
        CanvasRenderingContext2D.prototype.fillText=function(text,...args){
          window.drawn.add(String(text));
          if (/^(Entry|SL|TP)/.test(text)) {
            const rect=this.canvas.getBoundingClientRect();
            const pt=new DOMPoint(args[0],args[1]).matrixTransform(this.getTransform());
            if (rect.width>0 && rect.height>0)
              window.positions[text]=[pt.y*rect.height/this.canvas.height,rect.height];
          }
          return original.call(this,text,...args);
        };
      });
      async function shot(name) {
        await page.waitForTimeout(420);
        await page.screenshot({path:__dirname+'/'+width+'x'+height+'-'+name+'.png'});
        const size=await page.evaluate(()=>[document.documentElement.scrollWidth,document.body.scrollWidth,document.querySelector('#chart-container table').getBoundingClientRect().right]);
        console.log(width,name,size,errors);
        assert.ok(size.every(n=>n<=width));
        assert.deepEqual(errors,[]);
      }
      const tracePromise=page.waitForResponse(r=>r.url().includes('/api/decision-trace?'));
      await page.goto(base);
      const trace=await (await tracePromise).json();
      await page.waitForSelector('#signals-tbody tr.clickable',{state:'attached'});
      await page.waitForFunction(()=>document.querySelector('#crosshair-hud').textContent.includes('Disb'));
      await page.waitForSelector('.impulse span',{state:'attached'});
      await shot("WLDUSDT-15m");
      const frames=await page.evaluate(()=>[...document.querySelectorAll('.impulse span')].map(e=>[e.innerText,getComputedStyle(e).color]));
      console.log("HTF",frames);
      assert.deepEqual(frames.map(([name])=>name.split(" ")[0]),["1W","1D","4H","1H"]);
      for(const [name,color] of frames) assert.ok(/[▲▼—]$/.test(name) && color);
      const wld=await (await page.request.get(base+"/api/indicators?symbol=WLD%2FUSDT%3AUSDT&tf=15m&layers=liquidity")).json();
      const pp=wld.liquidity_zones.filter(z=>z.kind==="PP");
      console.log("WLD PP",pp.map(z=>z.structure+" "+z.direction));
      assert.ok(!pp.some((_,i)=>i>=3 && pp.slice(i-3,i+1).every(z=>z.structure==="PP_EARLY" && z.direction==="BULL")));
      if (!mobile) {
        const row=await page.locator('#signals-tbody tr').first().boundingBox();
        console.log('row bottom',row.y+row.height);
        assert.ok(row.y+row.height<=height);
      }
      const bar=page.locator('#decision-bar-ts');
      assert.equal((await bar.textContent()).includes('Архив'),Date.now()>1000*(trace.bar_close_time+900+60));
      if(mobile) await page.click('#decision-mobile-toggle');
      await page.click('#decision-expand-btn');
      await shot('details');
      assert.ok(await page.locator('#decision-facts .fact-chip:visible').count()>=trace.facts.length);
      await page.click('#decision-expand-btn');
      if(mobile) await page.click('#decision-mobile-toggle');
      const input=page.locator('#symbol-search');
      async function choose(symbol) {
        await input.fill(symbol);
        await page.locator('.symbol-item').filter({hasText:symbol}).first().click();
        await page.waitForFunction(s=>document.querySelector('#chart-title').textContent.includes(s),symbol);
      }
      if(width===1366) {
        await choose("BIRBUSDT");
        await page.waitForFunction(()=>document.querySelector(".impulse .tag-bull")?.innerText.includes("▲"));
        await shot("BIRBUSDT-impulse");
        const color=await page.evaluate(()=>getComputedStyle(document.querySelector(".impulse .tag-bull")).color);
        console.log("BIRB impulse",color);
        assert.notEqual(color,frames[0][1]);
      }
      await choose('UNIUSDT');
      const uniResponse=page.waitForResponse(r=>r.url().includes('/api/decision-trace?')&&r.url().includes('UNI')&&r.url().includes("tf=4h"));
      await page.evaluate(()=>drawn.clear());
      await page.click('[data-tf="4h"]');
      const uni=await (await uniResponse).json();
      await page.waitForFunction(()=>document.querySelector('#crosshair-hud').textContent.includes('Disb'));
      await page.check('#layer-htf_1d');
      await page.check('#layer-vrvp');
      await page.evaluate(()=>scrollTo(0,0));
      await shot('UNIUSDT-4h');
      assert.equal((await bar.textContent()).includes('Архив'),Date.now()>uni.archive_after_ms);
      assert.doesNotMatch(await page.textContent('#decision-bar'),/Отбой фитилём \(Отбой фитилём/);
      const tags=await page.evaluate(()=>[...drawn].filter(t=>t.includes("POC ")));
      console.log('UNI labels',tags);
      assert.ok(tags.length>0);
      for(const tag of tags) assert.match(tag,/POC \d+\.\d{3}$/);
      await page.click('[data-preset="exhaustion"]');
      await page.evaluate(()=>scrollTo(0,0));
      if(mobile){
        const cdp=await page.context().newCDPSession(page);
        for(const [x,y,dx,dy] of [[270,425,-160,0],[360,430,0,85],[80,510,155,0]]) {
          for(let i=0;i<=10;i++) await cdp.send("Input.dispatchTouchEvent",{type:i?'touchMove':'touchStart',touchPoints:[{x:x+dx*i/10,y:y+dy*i/10}]});
          await cdp.send("Input.dispatchTouchEvent",{type:'touchEnd',touchPoints:[]});
        }
      }
      await shot('exhaustion');
      await choose('1000PEPEUSDT');
      await page.click('[data-market="spot1d"]');
      await page.waitForSelector('#chart-empty-state button');
      await shot('1000PEPEUSDT-spot');
      assert.match(await page.innerText('#chart-empty-state'),/Нет дневной истории Binance Spot/);
      assert.doesNotMatch(await page.textContent('#decision-bar'),/Ошибка|Повторить|Загрузка/);
      await page.click('#chart-empty-state button');
      await page.check('#flt-active');
      await page.evaluate(()=>{drawn.clear();window.positions={}});
      const response=page.waitForResponse(r=>r.url().includes('/api/decision-trace?plan_id='));
      await page.locator(mobile?'#signals-cards .m-card':'#signals-tbody tr.clickable').first().click();
      const planTrace=await (await response).json();
      assert.ok(planTrace.active_plan && planTrace.active_plan.expires_at_ms>Date.now());
      await page.waitForFunction(()=>[...drawn].some(t=>t.includes('Entry')));
      await page.evaluate(()=>scrollTo(0,0));
      await shot('selected-plan');
      const labels=await page.evaluate(()=>[...drawn].filter(t=>/Entry|^SL|^TP/.test(t)));
      const coords=await page.evaluate(()=>window.positions);
      console.log(planTrace.symbol,labels,coords);
      for(const label of labels) {
        const [y,h]=coords[label];
        assert.ok(y>=0 && y<h);
      }
      for(const l of ['Entry','SL','TP',...(planTrace.active_plan.meta?.tp1_price?['TP1']:[])])assert.ok(labels.some(t=>t.startsWith(l)));
      await page.close();
    }
  } finally {await browser.close()}
})().catch(e=>{console.error(e);process.exitCode=1});
