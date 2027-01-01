const {test,expect}=require('@playwright/test');
const openSystem=async page=>{
 await page.goto('/');
 await expect(page.locator('#overview-project-rows')).toContainText('Synthetic product',{timeout:20000});
 await page.getByRole('button',{name:'System',exact:true}).click();
 await expect(page.locator('#view-capture')).toBeVisible();
};
// @covers FR-10
test('busy hours with no agent activity are flagged as unexplained load in System',async({page})=>{
 await openSystem(page);
 const card=page.locator('#view-capture .card',{has:page.locator('#idle-sum')});
 await expect(card.getByRole('heading',{name:'Load without agents'})).toBeVisible();
 await expect(page.locator('#idlemetric')).toHaveValue('cpu');
 // The fixture has six busy CPU hours; five carry no agent tokens or prompts.
 await expect(page.locator('#idle-sum')).toContainText('5 of 6 busy hours');
 await expect(page.locator('#idle-sum')).toContainText('83% of heavy load is unexplained by agents');
 const flagged=page.locator('#idletbl tr').filter({has:page.locator('td')});
 await expect(flagged).toHaveCount(5);
 for(let i=0;i<5;i++)await expect(flagged.nth(i).locator('td').nth(1)).toHaveText('95%');
 // Every flagged hour has zero tokens: the busy hour that has agent tokens is not listed.
 for(let i=0;i<5;i++)await expect(flagged.nth(i).locator('td').nth(5)).toHaveText('0');
 await expect(page.locator('#l-idle')).toContainText('flagged hour');
 // Raising the agent-activity ceiling to the top percentile explains the busy hour with tokens too.
 await page.locator('#idlehi').fill('50');
 await expect(page.locator('#idle-sum')).toContainText('busy hours');
});
// @covers FR-19
test('lagged correlation renders for host metrics and responds to the activity control',async({page})=>{
 await openSystem(page);
 const table=page.locator('#lagtbl');
 await expect(table.locator('th')).toHaveText(['metric','-3 h','-2 h','-1 h','0 h','+1 h','+2 h','+3 h','best']);
 const row=table.locator('tr',{has:page.locator('td',{hasText:'CPU busy'})});
 await expect(row).toHaveCount(1);
 await expect(row.locator('td[title^="r="]').first()).toBeVisible();
 await expect(row.locator('td').last()).toContainText(/h$/);
 const options=await page.locator('#lagvar option').allTextContents();
 expect(options).toEqual(['tokens','output tokens','LLM calls','your prompts','agent-written lines','commits']);
 const before=await table.innerHTML();
 await page.locator('#lagvar').selectOption('prompts');
 await expect(page.locator('#lagvar')).toHaveValue('prompts');
 // The fixture has no prompts, so there is no variance and every lag cell is blank.
 await expect(row.locator('td[title^="r="]')).toHaveCount(0);
 expect(await table.innerHTML()).not.toBe(before);
});
// @covers TRUST-02
test('host load and lag views live under System and not in the primary spending views',async({page})=>{
 await page.goto('/');
 await expect(page.locator('#overview-project-rows')).toContainText('Synthetic product',{timeout:20000});
 const ids=['#lagtbl','#lagvar','#idle-sum','#idletbl','#c-idle'];
 for(const id of ids)await expect(page.locator(`#view-capture ${id}`)).toHaveCount(1);
 for(const view of ['usage','costs','history','accounts'])
  for(const id of ids)await expect(page.locator(`#view-${view} ${id}`)).toHaveCount(0);
 for(const hash of ['overview','projects','sessions','accounts']){
  await page.locator(`.piq-primary-nav:visible a[href="#${hash}"]`).click();
  await expect(page.locator('#view-capture')).toBeHidden();
  for(const id of ids)await expect(page.locator(id)).toBeHidden();
 }
 await page.getByRole('button',{name:'System',exact:true}).click();
 await expect(page.locator('#lagtbl')).toBeVisible();
 await expect(page.locator('#idle-sum')).toBeVisible();
});
